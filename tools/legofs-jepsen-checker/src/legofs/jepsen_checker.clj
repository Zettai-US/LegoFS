(ns legofs.jepsen-checker
  "Adapters from LegoFS-generated EDN histories to real Jepsen/Knossos/Elle
  checkers. This namespace must not implement a substitute consistency checker."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.pprint :refer [pprint]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [knossos.history :as kh]
            [knossos.linear :as linear]
            [knossos.model :as model])
  (:gen-class))

(defn read-history-file
  [path]
  (with-open [reader (java.io.PushbackReader. (io/reader path))]
    (let [values (->> (repeatedly #(edn/read {:eof nil} reader))
                      (take-while some?)
                      vec)]
      (if (and (= 1 (count values))
               (sequential? (first values)))
        (vec (first values))
        values))))

(defn add-default-fields
  [operations]
  (mapv (fn [index operation]
          (-> operation
              (update :type keyword)
              (update :f keyword)
              (assoc :index (long (or (:index operation) index)))
              (assoc :time (long (or (:time operation) index)))))
        (range)
        operations))

(defn ensure-output-dir!
  [path]
  (let [directory (io/file path)]
    (.mkdirs directory)
    (.getCanonicalPath directory)))

(defn write-analysis!
  [output-dir file-name analysis]
  (let [path (io/file output-dir file-name)]
    (with-open [writer (io/writer path)]
      (binding [*out* writer]
        (pprint analysis)))
    (.getCanonicalPath path)))

(defn print-summary!
  [checker-name history-path analysis-path analysis]
  (println "checker=" checker-name)
  (println "history=" history-path)
  (println "analysis=" analysis-path)
  (println (str "valid?=" (:valid? analysis)))
  (flush))

(defn check-linearizable-register!
  [history-path output-dir]
  (let [output-dir (ensure-output-dir! output-dir)
        history (-> history-path read-history-file add-default-fields kh/parse-ops)
        analysis (linear/analysis (model/register) history)
        ;; Construct the Jepsen checker too, so API drift fails this adapter.
        _ (checker/linearizable {:model (model/register)
                                 :algorithm :linear})
        analysis-path (write-analysis! output-dir
                                       "linearizable-register-analysis.edn"
                                       analysis)]
    (print-summary! "jepsen-knossos-linearizable-register"
                    history-path
                    analysis-path
                    analysis)
    (if (= true (:valid? analysis)) 0 1)))

(defn check-rw-register!
  [history-path output-dir]
  (require '[elle.rw-register :as rw-register])
  (let [output-dir (ensure-output-dir! output-dir)
        history (-> history-path read-history-file add-default-fields h/history)
        analysis ((resolve 'rw-register/check)
                  {:consistency-models [:strict-serializable]
                   :linearizable-keys? true}
                  history)
        analysis-path (write-analysis! output-dir
                                       "rw-register-analysis.edn"
                                       analysis)]
    (print-summary! "elle-rw-register-strict-serializable"
                    history-path
                    analysis-path
                    analysis)
    (if (= true (:valid? analysis)) 0 1)))

(defn usage!
  []
  (binding [*out* *err*]
    (println "Usage:")
    (println "  clojure -M:check-linearizable-register <history.edn> <out-dir>")
    (println "  clojure -M:check-rw-register <history.edn> <out-dir>"))
  2)

(defn -main
  [& arguments]
  (let [[command history-path output-dir] arguments]
    (System/exit
     (try
       (case command
         "check-linearizable-register"
         (if (and history-path output-dir)
           (check-linearizable-register! history-path output-dir)
           (usage!))

         "check-rw-register"
         (if (and history-path output-dir)
           (check-rw-register! history-path output-dir)
           (usage!))

         (usage!))
       (catch Throwable error
         (binding [*out* *err*]
           (println "legofs-jepsen-checker failed")
           (println (.getMessage error))
           (.printStackTrace error))
         255)))))
