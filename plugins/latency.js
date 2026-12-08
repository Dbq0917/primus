'use strict';

var PrimusError = require('../errors').PrimusError
  , log = require('diagnostics')('primus:latency');

/**
 * Validate a single duration option. A duration must be a positive, finite
 * integer number of milliseconds. `0` (would time out immediately), fractional
 * values (sub-millisecond precision that the wire timestamps cannot express),
 * non numbers and `Infinity` are all rejected up front so a bad deployment
 * fails to start instead of failing silently at runtime.
 *
 * @param {Mixed} value The configured value.
 * @param {String} name The option name used in the error message.
 * @returns {Number} The validated, integer duration.
 * @api private
 */
function duration(value, name) {
  if ('number' !== typeof value || !isFinite(value) || value <= 0 || value % 1 !== 0) {
    throw new PrimusError(
      'The `' + name + '` option must be a positive integer number of ' +
      'milliseconds, received `' + value + '`'
    );
  }

  return value;
}

/**
 * Heartbeat round trip time (RTT) observability and on-demand probing.
 *
 * This is a server-only plugin: it does not change a single byte of the wire
 * protocol. It reuses the existing `primus::ping::<timestamp>` and
 * `primus::pong::<timestamp>` packets, so clients that have never heard of the
 * plugin keep working unchanged.
 *
 * Per spark it keeps a fixed set of fields. The stored numbers are overwritten
 * in place, never appended, so the memory cost is constant per connection and
 * does not grow with the amount of traffic.
 *
 * Options:
 *  - `latencyProbeTimeout` (Number, default 5000) Default timeout in
 *    milliseconds for an on-demand `spark.probe()`.
 *
 * @param {Primus} primus The Primus instance.
 * @param {Object} options The Primus options.
 * @api public
 */
function latency(primus, options) {
  options = options || {};

  var probeTimeout = 'latencyProbeTimeout' in options
    ? duration(options.latencyProbeTimeout, 'latencyProbeTimeout')
    : 5000;

  var Spark = primus.Spark;

  /**
   * Initialise the fixed-size bookkeeping state for a connection.
   *
   * @api private
   */
  Spark.prototype.initialise = function initialise() {
    this.latency = null;              // Last valid round trip time in ms.
    this._latencyPingAt = 0;          // Timestamp of the heartbeat in flight.
    this._latencyProbeAt = 0;         // Timestamp of the on-demand probe in flight.
    this._latencyProbeTimer = null;   // Probe timeout timer.
    this._latencyProbeCallback = null; // Probe completion callback.

    var spark = this;

    //
    // Take over pong handling by replacing the stock listener installed in
    // Spark's own initialise. Registering here keeps the wiring in lockstep
    // with the connection lifecycle, so a connection that ends before the
    // asynchronous `connection` event still has its probe cleaned up.
    //
    spark.ultron.remove('incoming::pong');
    spark.ultron.on('incoming::pong', function onPong(timestamp) {
      spark._latencyPong(timestamp);
    });

    spark.ultron.on('end', function cleanup() {
      spark.cleanupProbe(new PrimusError('Connection closed before the probe completed'));
    });
  };

  /**
   * Send a periodic heartbeat and, when a pong for the previous heartbeat is
   * still expected, measure its round trip time.
   *
   * The liveness decision is left untouched: when the spark is no longer
   * alive the connection is ended exactly as the stock heartbeat does. We only
   * piggy-back the RTT measurement on the same packet.
   *
   * @returns {undefined}
   * @api public
   */
  Spark.prototype.heartbeat = function heartbeat() {
    var spark = this;

    if (!spark.alive) {
      return spark.end(undefined, { reconnect: true });
    }

    var now = Date.now();

    spark.alive = false;
    spark._latencyPingAt = now;
    spark.emit('outgoing::ping', now);
    spark._write('primus::ping::' + now);
  };

  /**
   * Handle an incoming pong. Only pongs that match a ping currently in flight
   * are considered fresh; a late or duplicated receipt (for example one that
   * arrives after the next ping was already sent) is ignored and can never
   * corrupt the reported latency.
   *
   * @param {Number} timestamp The timestamp echoed back by the client.
   * @api private
   */
  Spark.prototype._latencyPong = function _latencyPong(timestamp) {
    var spark = this
      , now = Date.now();

    spark.alive = true;

    if (timestamp === spark._latencyProbeAt) {
      var probeCallback = spark._latencyProbeCallback;

      spark.cleanupProbe();
      spark.latency = now - timestamp;
      if (probeCallback) probeCallback(null, spark.latency);
    }

    //
    // A pong can answer both the on-demand probe and the periodic heartbeat
    // when they share the same millisecond timestamp. Guard each assignment so
    // an expired receipt never overwrites a fresh measurement.
    //
    if (timestamp === spark._latencyPingAt) {
      spark.latency = now - timestamp;
      spark._latencyPingAt = 0;
    }

    spark.emit('heartbeat');
  };

  //
  // Methods are assigned directly to the per-instance Spark prototype instead
  // of through `Spark.readable`, whose static helper always targets the shared
  // global Spark prototype. Direct assignment keeps the plugin scoped to this
  // Primus instance and leaves other instances (and the global Spark) untouched.
  //

  /**
   * Cancel a pending on-demand probe. When an error is supplied the waiting
   * probe callback is settled with it, so closing a connection or replacing a
   * probe can never leave a caller waiting forever. On the success path the
   * callback is already cleared before this runs, preventing a double invoke.
   *
   * @param {Error} err Optional error used to settle the pending callback.
   * @returns {Spark}
   * @api public
   */
  Spark.prototype.cleanupProbe = function cleanupProbe(err) {
    var callback = this._latencyProbeCallback;

    if (this._latencyProbeTimer) {
      clearTimeout(this._latencyProbeTimer);
    }

    this._latencyProbeTimer = null;
    this._latencyProbeAt = 0;
    this._latencyProbeCallback = null;

    if (err && callback) callback(err);

    return this;
  };

  /**
   * Probe this single connection on demand. Sends a heartbeat packet and
   * resolves with the measured round trip time once the matching pong arrives.
   *
   * If no matching pong is received within `timeout` milliseconds the
   * callback receives an explicit error and the probe is cleaned up, so a
   * missing answer can never leave a dangling timer or a hanging callback.
   *
   * @param {Number} timeout Optional timeout in ms, defaults to the configured value.
   * @param {Function} callback Completion callback `(err, rtt)`.
   * @returns {Spark}
   * @api public
   */
  Spark.prototype.probe = function probe(timeout, callback) {
    var spark = this;

    if ('function' === typeof timeout) {
      callback = timeout;
      timeout = probeTimeout;
    } else {
      timeout = duration(timeout, 'timeout');
    }

    if ('function' !== typeof callback) {
      throw new PrimusError('spark.probe requires a callback function');
    }

    if (Spark.CLOSED === spark.readyState) {
      callback(new PrimusError('Cannot probe a closed connection'));
      return spark;
    }

    //
    // Replace any probe still in flight by settling it first, so at most one
    // on-demand probe per connection is tracked.
    //
    if (spark._latencyProbeTimer) {
      spark.cleanupProbe(new PrimusError('Probe superseded by a newer probe'));
    }

    var now = Date.now();
    spark._latencyProbeAt = now;
    spark._latencyProbeCallback = callback;
    spark.emit('outgoing::ping', now);
    spark._write('primus::ping::' + now);

    spark._latencyProbeTimer = setTimeout(function onTimeout() {
      var expired = spark._latencyProbeCallback;

      spark._latencyProbeTimer = null;
      spark._latencyProbeAt = 0;
      spark._latencyProbeCallback = null;

      log('probe for spark %s timed out after %d ms', spark.id, timeout);
      if (expired) expired(new PrimusError('Probe timed out after ' + timeout + ' ms'));
    }, timeout);

    if ('function' === typeof spark._latencyProbeTimer.unref) {
      spark._latencyProbeTimer.unref();
    }

    return spark;
  };

}

//
// Expose the validated default so the constructor can reuse it.
//
module.exports = {
  server: latency,
  duration: duration
};
