(defproject append-sqlite.jepsen "0.1.0"
  :description "Jepsen test of the SQLite VFS"
  :license {:name "Apache-2.0"}
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [org.clojure/data.json "2.5.1"]
                 [jepsen "0.3.16"]]
  :main append-sqlite.jepsen
  :jvm-opts ["-Xmx6g" "-Djava.awt.headless=true"])
