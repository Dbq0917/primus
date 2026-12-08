describe('Latency plugin', function () {
  'use strict';

  var common = require('./common')
    , Primus = common.Primus
    , http = require('http')
    , expect = common.expect
    , server
    , primus;

  describe('default behaviour', function () {
    beforeEach(function beforeEach(done) {
      server = http.createServer();
      primus = new Primus(server, { pingInterval: false });
      server.listen(common.port, done);
    });

    afterEach(function afterEach(done) {
      primus.destroy(done);
    });

    it('does not add latency state or probe when disabled', function () {
      var spark = new primus.Spark();

      expect(spark.latency).to.equal(undefined);
      expect(spark.probe).to.equal(undefined);
      expect(spark.heartbeat).to.equal(Primus.Spark.prototype.heartbeat);
    });

    it('keeps the stock liveness and heartbeat semantics when disabled', function (done) {
      var spark = new primus.Spark();

      spark.on('heartbeat', function () { done(); });
      spark.emit('incoming::data', JSON.stringify('primus::pong::' + Date.now()));
      expect(spark.alive).to.equal(true);
    });
  });

  describe('configuration validation', function () {
    beforeEach(function beforeEach() {
      primus = null;
      server = null;
    });

    afterEach(function afterEach(done) {
      if (primus) return primus.destroy(done);
      try {
        server.close(function closed() { done(); });
      } catch (err) {
        done();
      }
    });

    [0, 0.5, -1, -100, '100', NaN, Infinity, null].forEach(function invalid(value) {
      it('rejects a zero or non positive integer latencyProbeTimeout: ' + String(value), function () {
        server = http.createServer();

        expect(function construct() {
          primus = new Primus(server, {
            latency: true,
            pingInterval: false,
            latencyProbeTimeout: value
          });
        }).to.throw(/latencyProbeTimeout/);
      });
    });

    it('accepts a positive integer latencyProbeTimeout', function () {
      server = http.createServer();
      primus = new Primus(server, {
        latency: true,
        pingInterval: false,
        latencyProbeTimeout: 250
      });

      expect(primus).to.be.instanceOf(Primus);
    });

    it('rejects a fractional timeout passed directly to probe', function (done) {
      server = http.createServer();
      primus = new Primus(server, { latency: true, pingInterval: false });
      server.listen(common.port, function listening() {
        var spark = new primus.Spark();

        expect(function probe() {
          spark.probe(12.5, function () {});
        }).to.throw(/timeout/);

        primus.destroy(done);
      });
    });
  });

  describe('round trip measurement', function () {
    beforeEach(function beforeEach(done) {
      server = http.createServer();
      primus = new Primus(server, { latency: true, pingInterval: false });
      server.listen(common.port, done);
    });

    afterEach(function afterEach(done) {
      primus.destroy(done);
    });

    function pong(spark, timestamp) {
      spark.emit('incoming::data', JSON.stringify('primus::pong::' + timestamp));
    }

    it('starts without a latency reading', function () {
      var spark = new primus.Spark();

      expect(spark.latency).to.equal(null);
    });

    it('records the round trip time of a periodic heartbeat', function (done) {
      var spark = new primus.Spark();

      spark.on('outgoing::ping', function ping(timestamp) {
        setTimeout(function reply() {
          pong(spark, timestamp);
          expect(spark.latency).to.be.a('number');
          expect(spark.latency).to.be.at.least(0);
          expect(spark.alive).to.equal(true);
          done();
        }, 5);
      });

      spark.heartbeat();
    });

    it('ignores a stale pong that does not match a ping in flight', function (done) {
      var spark = new primus.Spark()
        , now = Date.now()
        , staleTimestamp = now - 1000
        , freshTimestamp = now;

      //
      // Simulate a heartbeat in flight, then a newer heartbeat that retires
      // the timestamp the still-owed pong would carry.
      //
      spark._latencyPingAt = staleTimestamp;
      spark.alive = false;
      spark._latencyPingAt = freshTimestamp;

      //
      // The late receipt for the retired ping must not touch the reading.
      //
      pong(spark, staleTimestamp);
      expect(spark.latency).to.equal(null);
      expect(spark.alive).to.equal(true);

      //
      // Only the receipt matching the current in-flight heartbeat counts.
      //
      pong(spark, freshTimestamp);
      expect(spark.latency).to.be.a('number');
      done();
    });

    it('keeps a constant, single latency field regardless of message volume', function () {
      var spark = new primus.Spark();

      //
      // Exactly one public reading plus a fixed, reused set of internal fields.
      // Nothing is appended per message, so the number of fields is constant.
      //
      var latencyKeys = Object.keys(spark).filter(function latencyKey(key) {
        return key.indexOf('latency') !== -1;
      });

      expect(latencyKeys).to.have.length(5);
      expect(spark.latency).to.equal(null);

      spark.latency = 12;
      spark.latency = 34;

      expect(spark.latency).to.equal(34);
      expect(Array.isArray(spark.latency)).to.equal(false);
    });

    it('still ends the connection on the first unanswered heartbeat', function (done) {
      var spark = new primus.Spark();

      primus.on('disconnection', function (socket) {
        expect(socket).to.equal(spark);
        done();
      });

      spark.heartbeat();
      spark.heartbeat();
    });
  });

  describe('on demand probe', function () {
    beforeEach(function beforeEach(done) {
      server = http.createServer();
      primus = new Primus(server, {
        latency: true,
        pingInterval: false,
        latencyProbeTimeout: 200
      });
      server.listen(common.port, done);
    });

    afterEach(function afterEach(done) {
      primus.destroy(done);
    });

    it('resolves with the measured round trip time', function (done) {
      var spark = new primus.Spark();

      spark.on('outgoing::ping', function ping(timestamp) {
        setTimeout(function reply() {
          spark.emit('incoming::data', JSON.stringify('primus::pong::' + timestamp));
        }, 5);
      });

      spark.probe(function probed(err, rtt) {
        expect(err).to.equal(null);
        expect(rtt).to.be.a('number');
        expect(spark.latency).to.equal(rtt);
        expect(spark._latencyProbeTimer).to.equal(null);
        done();
      });
    });

    it('times out with an explicit error when no pong arrives', function (done) {
      var spark = new primus.Spark();

      spark.probe(30, function probed(err) {
        expect(err).to.be.instanceof(Error);
        expect(err.message).to.match(/timed out/);
        expect(spark._latencyProbeTimer).to.equal(null);
        expect(spark._latencyProbeCallback).to.equal(null);
        done();
      });
    });

    it('settles the previous probe when a newer probe supersedes it', function (done) {
      var spark = new primus.Spark()
        , timestamps = []
        , settled = 0;

      spark.on('outgoing::ping', function ping(timestamp) {
        timestamps.push(timestamp);
      });

      spark.probe(100, function first(err) {
        settled++;
        expect(err).to.be.instanceof(Error);
        expect(err.message).to.match(/superseded/);
      });

      spark.probe(100, function second(err, rtt) {
        settled++;
        expect(err).to.equal(null);
        expect(rtt).to.be.a('number');
        expect(settled).to.equal(2);
        done();
      });

      setTimeout(function reply() {
        spark.emit('incoming::data', JSON.stringify('primus::pong::' + timestamps[1]));
      }, 5);
    });

    it('fails immediately when probing a closed connection', function (done) {
      var spark = new primus.Spark();

      spark.end();
      spark.probe(function probed(err) {
        expect(err).to.be.instanceof(Error);
        expect(err.message).to.match(/closed/);
        done();
      });
    });

    it('settles a pending probe with an error when the connection ends', function (done) {
      var spark = new primus.Spark();

      spark.probe(function probed(err) {
        expect(err).to.be.instanceof(Error);
        expect(err.message).to.match(/closed/);
        done();
      });

      spark.end(undefined, { reconnect: true });
    });
  });
});
