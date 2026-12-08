'use strict';

describe('Latency plugin integration', function () {
  var common = require('./common')
    , Primus = common.Primus
    , http = require('http')
    , expect = common.expect
    , server
    , primus
    , port;

  beforeEach(function beforeEach(done) {
    server = http.createServer();
    port = common.port;
    primus = new Primus(server, {
      transformer: 'websockets',
      latency: true,
      pingInterval: false,
      latencyProbeTimeout: 100
    });

    server.listen(port, done);
  });

  afterEach(function afterEach(done) {
    primus.destroy(done);
  });

  it('measures a real round trip over an unmodified ping/pong exchange', function (done) {
    var Socket = primus.Socket
      , client = new Socket('http://localhost:' + port);

    primus.on('connection', function connected(spark) {
      expect(spark.latency).to.equal(null);

      spark.on('outgoing::data', function waitForPing(packet) {
        //
        // The on-wire packet is still the exact stock protocol string.
        //
        if (packet.indexOf('primus::ping::') !== -1) {
          expect(packet).to.match(/"primus::ping::\d+"/);
        }
      });

      spark.probe(function probed(err, rtt) {
        expect(err).to.equal(null);
        expect(rtt).to.be.a('number');
        expect(rtt).to.be.at.least(0);
        expect(spark.latency).to.equal(rtt);

        client.end();
        done();
      });
    });
  });

  it('times out with an explicit error when the client never answers', function (done) {
    //
    // A bare WebSocket that accepts the connection but never replies to pings,
    // standing in for an unresponsive / old client path.
    //
    var WebSocket = require('ws')
      , address = 'ws://localhost:' + port + '/primus'
      , raw = new WebSocket(address);

    primus.on('connection', function connected(spark) {
      spark.probe(80, function probed(err) {
        expect(err).to.be.instanceOf(Error);
        expect(err.message).to.match(/timed out/);
        expect(spark._latencyProbeTimer).to.equal(null);

        raw.terminate();
        done();
      });
    });

    raw.on('error', function ignore() {});
  });

  it('collects latency for every connection in one place', function (done) {
    var Socket = primus.Socket
      , clients = []
      , sparks = []
      , connected = 0;

    primus.on('connection', function onConnection(spark) {
      sparks.push(spark);
      connected++;

      if (connected !== 2) return;

      primus.forEach(function each(active) {
        expect(active.probe).to.be.a('function');
      });

      var answered = 0;
      sparks.forEach(function each(spark) {
        spark.probe(function probed(err, rtt) {
          expect(err).to.equal(null);
          expect(rtt).to.be.a('number');

          answered++;
          if (answered === 2) {
            clients.forEach(function close(client) { client.end(); });
            done();
          }
        });
      });
    });

    clients.push(new Socket('http://localhost:' + port));
    clients.push(new Socket('http://localhost:' + port));
  });
});
