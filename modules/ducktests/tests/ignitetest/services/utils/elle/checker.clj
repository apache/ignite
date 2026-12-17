; Licensed to the Apache Software Foundation (ASF) under one or more
; contributor license agreements.  See the NOTICE file distributed with
; this work for additional information regarding copyright ownership.
; The ASF licenses this file to You under the Apache License, Version 2.0
; (the "License"); you may not use this file except in compliance with
; the License.  You may obtain a copy of the License at
;
;    http://www.apache.org/licenses/LICENSE-2.0
;
; Unless required by applicable law or agreed to in writing, software
; distributed under the License is distributed on an "AS IS" BASIS,
; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
; See the License for the specific language governing permissions and
; limitations under the License.

(ns checker
  "Checks one list-append history, one EDN operation per line.
  Each invocation runs one Elle consistency model and keeps its findings."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [jepsen.history :as h]
            [elle.list-append :as la]))

(def shown "Findings printed per type." 5)

(defn load-ops
  "Reads the history, limits failed invocations to observed operations and finds unmatched invocations."
  [path]
  (let [ops (with-open [r (io/reader path)]
              (mapv edn/read-string (line-seq r)))
        shortened (volatile! {})
        open (reduce-kv
              (fn [m index {:keys [process type value]}]
                (if (= :invoke type)
                  (assoc m process index)
                  (let [invocation (get m process)]
                    ;; Elle can infer writes from planned appends unless the failed pair is shortened.
                    (when (and (= :fail type) invocation
                               (< (count value) (count (:value (ops invocation)))))
                      (vswap! shortened assoc invocation (count value)))

                    (dissoc m process))))
              {} ops)]

    [(reduce-kv (fn [events index n] (update-in events [index :value] subvec 0 n)) ops @shortened)
     (map ops (vals open))]))

(defn observed-read
  "Finds a transaction that read this value of the key."
  [history key value]
  (let [read? #{[:r key value]}]
    (some (fn [op]
            (when (and (#{:ok :info} (:type op)) (some read? (:value op)))
              op))
          history)))

(defn print-findings
  "Shows a bounded sample of each anomaly and the reads behind conflicting lists."
  [mode history anomalies]
  (doseq [[kind findings] (sort-by key anomalies)
          finding (if (sequential? findings) (take shown findings) [findings])]
    (let [details (if (= :incompatible-order kind)
                    (assoc finding :reads (mapv #(observed-read history (:key finding) %) (:values finding)))
                    finding)]
      (println "ANOMALY" mode (name kind) (pr-str details)))))

(defn check-history
  "Completes interrupted operations with unknown outcomes before checking one model."
  [mode output start ops open]
  (let [model (case mode "serializable" :serializable "strict" :strict-serializable)
        completions (mapv #(assoc % :type :info) open)
        indexed (mapv #(assoc %2 :index %1) (range) (into ops completions))
        history (h/history indexed {:dense-indices? true})
        loaded (System/nanoTime)
        res (la/check {:consistency-models [model]
                       :directory (or output (str "elle/" mode))
                       :max-plot-bytes 0}
                      history)
        checked (System/nanoTime)]
    (when (seq completions)
      (println "NORMALIZED" mode (pr-str (frequencies (map :type completions)))))

    (print-findings mode history (:anomalies res))

    (println (str "CHECKER " mode " valid=" (:valid? res) " anomalies=" (pr-str (vec (:anomaly-types res)))
                  " load_ms=" (quot (- loaded start) 1000000)
                  " ms=" (quot (- checked loaded) 1000000)))))

(let [[mode path output state] *command-line-args*]
  (try
    (let [start (System/nanoTime)
          [ops open] (load-ops path)]
      (if (and (= state "completed") (seq open))
        (println (str "CHECKER " mode " missing_outcomes=" (count open)))
        (check-history mode output start ops open)))
    (catch Throwable e
      (.printStackTrace e)
      (println (str "CHECKER " mode " error=" (pr-str (str e))))))

  (flush)
  (shutdown-agents)
  (System/exit 0))
