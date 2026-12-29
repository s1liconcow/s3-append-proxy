(ns append-sqlite.jepsen
  "Checks that transactions on one SQLite database, from processes on several hosts, are
  strictly serializable while processes, hosts and networks fail. `run.py` prepares the
  hosts, which are network namespaces of this machine."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.java.shell :refer [sh]]
            [clojure.string :as str]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [history :as h]
                    [nemesis :as n]
                    [net :as net]
                    [tests :as tests]
                    [util :as util]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.control.core :as remote]
            [jepsen.control.util :as cu]
            [jepsen.nemesis.combined :as nc]
            [jepsen.os :as os]
            [jepsen.tests.cycle.append :as append])
  (:import (java.net InetSocketAddress Socket SocketTimeoutException)))

(def storage "The address of the append service." "10.77.0.100")
(def endpoint (str "http://" storage ":8787"))
(def token "jepsen")
(def modes ["none" "in-process" "standalone" "mixed"])

(defrecord Namespace [host]
  remote/Remote
  (connect [this spec] (assoc this :host (:host spec)))
  (disconnect! [this])
  (execute! [_ _ {:keys [cmd in] :as action}]
    (merge action (apply sh "ip" "netns" "exec" host "bash" "-c" cmd
                         (when in [:in in]))))
  ; All hosts have the same files.
  (upload! [_ _ from to _] (apply sh "cp" (conj (vec (flatten [from])) to)))
  (download! [_ _ from to _] (apply sh "cp" (conj (vec (flatten [from])) to))))

(defn index [test node] (.indexOf ^java.util.List (:nodes test) node))

(defn mode
  "How the process of a node coordinates."
  [test node]
  (case (:mode test)
    "mixed" (if (= 2 (index test node)) "standalone" "in-process")
    (:mode test)))

(defn serves?
  "Whether a node also runs `append-sqlite serve`. In mixed mode, the others fill in for it."
  [test node]
  (and (#{"standalone" "mixed"} (:mode test)) (= node (first (:nodes test)))))

(defn address
  "Where the process of a node listens. With one host, all are on the first."
  [test node]
  [(if (:one-host test) (first (:nodes test)) node) (+ 7000 (index test node))])

(defn coordinator
  "The address of the present coordinator, or nil."
  [test]
  (let [{:keys [exit out err]} (sh "timeout" "5" (str (:bin test) "/append-sqlite")
                                   "--endpoint" endpoint "--allow-http" "info" (:database test)
                                   :env {"APPEND_BEARER_TOKEN" token})]
    (if (zero? exit)
      (second (re-find #"coordinator: (\S+)" out))
      (throw (ex-info "no answer" {:err err})))))

(defn environment [test node]
  (cond-> {:APPEND_ENDPOINT                endpoint
           :APPEND_ALLOW_HTTP              "1"
           :APPEND_BEARER_TOKEN            token
           :S3_APPEND_SQLITE_COORDINATION  (mode test node)
           :S3_APPEND_SQLITE_KEEP          "60s"
           :S3_APPEND_SQLITE_STALENESS     (:staleness test)}
    (not (:one-host test)) (assoc :S3_APPEND_SQLITE_HOST node)
    ; Every start gets another clock.
    (:skew test) (merge {:LD_PRELOAD                   "/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1"
                         :FAKETIME_DONT_FAKE_MONOTONIC "1"
                         :FAKETIME                     (format "%+d x%.2f"
                                                               (- (rand-int 41) 20)
                                                               (+ 0.95 (rand 0.1)))})))

(defn file [node suffix] (str "/tmp/append-jepsen/" node suffix))

(defn start! [test node]
  (let [[host port] (address test node)
        env         (environment test node)
        ; The address may still be taken by connections of a killed process.
        run         (fn [suffix & command]
                      (cu/start-daemon! {:pidfile           (file node (str suffix ".pid"))
                                         :logfile           (file node (str suffix ".log"))
                                         :chdir             "/tmp"
                                         :match-executable? false
                                         :env               env}
                                        "/usr/sbin/ip" :netns :exec host
                                        "/bin/bash" "-c" (str/join " " command)))]
    (run "" "exec" (str (:bin test) "/examples/sqlite-node") (str host ":" port) (:database test))
    (when (serves? test node)
      (let [tool (str (:bin test) "/append-sqlite")]
        (run ".serve"
          "until" tool "info" (:database test) ">/dev/null 2>&1; do sleep 0.2; done; exec"
          tool "serve" (:database test) "--lease 3s --listen" (str node ":8790"))))))

(defn signal! [node signal]
  (doseq [suffix ["" ".serve"]]
    (let [pidfile (file node (str suffix ".pid"))]
      (when (cu/exists? pidfile)
        (c/exec :bash :-c (str "kill -" signal " $(cat " pidfile ") || true"))
        (when (= signal "KILL") (c/exec :rm :-f pidfile))))))

(defrecord Processes []
  db/DB
  (setup! [_ test node]
    (c/exec :mkdir :-p "/tmp/append-jepsen")
    (c/exec :rm :-f (file node ".log") (file node ".serve.log"))
    (start! test node)
    (let [[host port] (address test node)]
      (util/await-fn #(.close (Socket. ^String host (int port)))
                     {:log-message "Waiting for the process", :timeout 30000})))
  (teardown! [_ _ node] (signal! node "KILL"))
  db/Kill
  (start! [_ test node] (start! test node))
  (kill! [_ _ node] (signal! node "KILL"))
  db/Pause
  (pause! [_ _ node] (signal! node "STOP"))
  (resume! [_ _ node] (signal! node "CONT"))
  db/Primary
  (setup-primary! [_ _ _])
  (primaries [_ test]
    ; The address names the host. With one host, a random node will do.
    (let [url (try (coordinator test) (catch Exception _))]
      (if (:one-host test)
        (when url [(rand-nth (:nodes test))])
        (filter #(and url (str/includes? url (str "//" % ":"))) (:nodes test)))))
  db/LogFiles
  (log-files [_ test node]
    (cond-> [(file node ".log")]
      (serves? test node)
      (conj (file node ".serve.log")))))

(defn ask [{:keys [socket reader]} line]
  (doto (.getOutputStream ^Socket socket)
    (.write (.getBytes (str line "\n")))
    (.flush))
  (if-let [reply (.readLine ^java.io.BufferedReader reader)]
    (json/read-str reply :key-fn keyword)
    (throw (java.io.EOFException. "the process ended"))))

(defn complete [op reply]
  (let [op (assoc op :type (keyword (:type reply)))]
    (if (= :ok (:type op))
      (assoc op :value (:value reply))
      (assoc op :error (:error reply)))))

(defrecord Client [socket reader]
  client/Client
  (open! [this test node]
    (let [[host port] (address test node)
          socket      (doto (Socket.)
                        (.setTcpNoDelay true)
                        (.connect (InetSocketAddress. ^String host (int port)) 2000)
                        (.setSoTimeout 12000))]
      (assoc this :socket socket :reader (io/reader socket))))
  (setup! [_ _])
  (invoke! [this test op]
    (try
      (case (:f op)
        :coordinator (assoc op :type :ok, :value (coordinator test))
        :check       (complete op (ask this "check"))
        :txn (let [done (complete op (ask this (json/write-str (:value op))))]
               (update done :value (partial mapv (fn [[f k v]] [(keyword f) k v])))))
      (catch Exception error
        ; What only reads can be tried again, whatever has happened.
        (let [reads (or (not= :txn (:f op)) (every? #(= :r (first %)) (:value op)))
              type  (if reads :fail :info)]
          (when-not (= :coordinator (:f op)) (.close ^Socket socket))
          (assoc op :type type, :error [(.getSimpleName (class error)) (.getMessage error)])))))
  (teardown! [_ _])
  (close! [_ _] (.close ^Socket socket))
  client/Reusable
  (reusable? [_ _] false))

(defn storage-package
  "Cuts some nodes off from the append service, but not from each other."
  [{:keys [faults interval]}]
  (let [cut  (fn [test _]
               (let [nodes (take (inc (rand-int (count (:nodes test)))) (shuffle (:nodes test)))]
                 {:type :info, :f :cut-storage, :value (zipmap nodes (repeat [storage]))}))
        mend {:type :info, :f :mend-storage, :value nil}
        on   (contains? faults :storage)]
    {:nemesis         (n/compose {{:cut-storage :start, :mend-storage :stop} (n/partitioner)})
     :generator       (when on (gen/stagger interval (gen/flip-flop cut (gen/repeat mend))))
     :final-generator (when on mend)
     :perf            #{{:name "storage", :start #{:cut-storage}, :stop #{:mend-storage}
                         :color "#A0C8E9"}}}))

(defn only [f checker]
  (reify checker/Checker
    (check [_ test history opts]
      (checker/check checker test (h/filter #(= f (:f %)) history) opts))))

(defn all-ok
  "The database is intact at the end."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [values (->> history (filter h/ok?) (map :value) frequencies)]
        {:valid? (= #{"ok"} (set (keys values))), :values values}))))

(defn coordinated
  "Whether there was a coordinator when there should be one, and only then."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [seen (->> history (filter h/ok?) (map :value))
            some (remove nil? seen)]
        {:valid?       (case (:mode test)
                         "none"  (empty? some)
                         (boolean (seq some)))
         :asked        (count seen)
         :found        (count some)
         :coordinators (count (distinct some))}))))

(defn append-test [opts]
  (let [db       (->Processes)
        faults   (cond-> (:faults opts) (:one-host opts) (disj :partition))
        interval (:nemesis-interval opts)
        workload (append/test {:key-count          8
                               :max-txn-length     4
                               :max-writes-per-key 64
                               :consistency-models [:strict-serializable]})
        faulty   {:db        db
                  :faults    faults
                  :interval  interval
                  :partition {:targets [:one :majority :majorities-ring :primaries]}
                  :kill      {:targets [:one :minority :all :primaries]}
                  :pause     {:targets [:one :minority :primaries]}}
        package  (nc/compose-packages [(nc/partition-package faulty)
                                       (nc/db-package faulty)
                                       (storage-package faulty)])
        load     (->> (:generator workload)
                      (gen/stagger (/ (:rate opts))))
        clients  (gen/reserve 1 (gen/stagger 1 (gen/repeat {:f :coordinator})) load)]
    (merge tests/noop-test
           opts
           {:name            (str "sqlite " (:mode opts)
                                  (when (:one-host opts) " one-host")
                                  (when (:skew opts) " skew"))
            :database        (str "jepsen-" (System/currentTimeMillis))
            :os              os/noop
            :remote          (->Namespace nil)
            :net             net/iptables
            :db              db
            :client          (->Client nil nil)
            :nemesis         (:nemesis package)
            :pure-generators true
            :checker         (checker/compose
                               {:perf         (checker/perf {:nemeses (:perf package)})
                                :stats        (only :txn (checker/stats))
                                :exceptions   (checker/unhandled-exceptions)
                                :elle         (only :txn (:checker workload))
                                :intact       (only :check (all-ok))
                                :coordination (only :coordinator (coordinated))})
            :generator       (gen/phases
                               (->> clients
                                    (gen/nemesis (gen/phases (gen/sleep 5) (:generator package)))
                                    (gen/time-limit (:time-limit opts)))
                               (gen/nemesis (:final-generator package))
                               (gen/log "Healed")
                               (gen/sleep 8)
                               (gen/clients (gen/each-thread (gen/until-ok {:f :check}))))})))

(def options
  [[nil "--mode MODE" "Who coordinates: none, in-process, standalone, or mixed"
    :default "in-process"
    :validate [(set modes) (str "one of " modes)]]
   [nil "--one-host" "Run all processes on the first host"]
   [nil "--skew" "Give each process a wrong clock"]
   [nil "--faults LIST" "Of kill, pause, partition and storage, or none"
    :default #{:kill :pause :partition :storage}
    :parse-fn (fn [s] (->> (str/split s #",") (map keyword) (remove #{:none}) set))]
   [nil "--nemesis-interval SECONDS" "Time between faults"
    :default 5 :parse-fn parse-long]
   [nil "--rate HZ" "Transactions per second"
    :default 200 :parse-fn parse-double]
   [nil "--staleness DURATION" "Let transactions begin with an old state, which this must find"
    :default "0s"]
   [nil "--bin DIRECTORY" "Where the programs are" :default "target/release"]])

(defn -main [& args]
  (cli/run! (cli/single-test-cmd {:test-fn append-test, :opt-spec options}) args))
