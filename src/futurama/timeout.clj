(ns futurama.timeout
  (:require [clojure.core.async.impl.protocols :as impl]
            [clojure.core.async.impl.dispatch :as dispatch]
            [clojure.core.async.impl.timers :as timers])
  (:import [java.util.concurrent DelayQueue]
           [java.util.concurrent.locks Lock]))

(defn timeout [ms]
  @timers/timeout-daemon
  (let [start (System/nanoTime)] ; only use nano time to get the
                                 ; relative diff between creation and
                                 ; handler registering
    (reify
      impl/ReadPort
      (take! [port fn1-handler]
        (let [now (System/nanoTime)
              delay (long (- ms (/ (- now start) 1e6)))
              action (reify
                       impl/Channel
                       (close! [_]
                         (.lock ^Lock fn1-handler)
                         (if-let [good (and (impl/active? fn1-handler)
                                            (impl/commit fn1-handler))]
                           (do
                             (.unlock ^Lock fn1-handler)
                             (dispatch/run (fn [] (good nil))))
                           (.unlock ^Lock fn1-handler))))]
          (if (pos? delay)
            (let [entry (timers/->TimeoutQueueEntry
                         action
                         (+ (System/currentTimeMillis) delay))]
              (.put ^DelayQueue  @#'timers/timeouts-queue entry))
            (impl/close! action)))
        nil)
      impl/Channel
      (close! [chan])
      (closed? [chan]
        (not (pos? (- (System/nanoTime) start)))))))
