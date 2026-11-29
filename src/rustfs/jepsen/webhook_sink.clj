(ns rustfs.jepsen.webhook-sink
  "Embedded controllable HTTP Webhook receiver for self-contained RustFS Bucket
  Notification Jepsen chaos testing.

  Records every S3 Event Notification POSTed by RustFS and supports live target
  outage injection (`:healthy`, `:error-500`, `:blackhole-slow`) so Jepsen can
  simultaneously prove:
    1. S3 data-path PUT/DELETE latency is never blocked by notification outages.
    2. Prefix/suffix event filtering delivers every matching event and zero
       non-matching events.
    3. Queued events drain cleanly (at-least-once) once the sink recovers."
  (:require [clojure.string :as str]
            [rustfs.jepsen.admin :as admin])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress URLDecoder]
           [java.nio.charset StandardCharsets]
           [java.util.concurrent ExecutorService Executors ThreadFactory]))

(defn extract-s3-event-keys
  "Extract URL-decoded object keys from an S3 Event Notification JSON payload."
  [^String body]
  (let [doc (admin/response-json {:status 200 :body body})
        records (or (get doc "Records")
                    (when (map? doc) [doc])
                    [])]
    (vec
     (for [r records
           :let [raw-key (or (get-in r ["s3" "object" "key"])
                             (get r "Key"))]
           :when (and (string? raw-key) (not (str/blank? raw-key)))]
       (try
         (URLDecoder/decode ^String raw-key StandardCharsets/UTF_8)
         (catch Throwable _ raw-key))))))

(defn- send-response!
  [^HttpExchange exch status ^String msg]
  (let [bs (.getBytes msg StandardCharsets/UTF_8)]
    (.sendResponseHeaders exch (int status) (alength bs))
    (with-open [out (.getResponseBody exch)]
      (.write out bs))))

(defn start-sink!
  "Start an embedded HTTP webhook receiver on `bind-host`:`port` (0 = ephemeral).
  Returns a sink map with `:server`, `:port`, `:url`, `:mode`, `:events`, `:requests`."
  [{:keys [bind-host port advertise-host path slow-delay-ms]
    :or {bind-host "0.0.0.0" port 0 advertise-host "127.0.0.1" path "/webhook" slow-delay-ms 3000}}]
  (let [mode (atom :healthy)
        events (atom [])
        requests (atom 0)
        tf (reify ThreadFactory
             (newThread [_ r]
               (doto (Thread. r "rustfs-jepsen-webhook-sink")
                 (.setDaemon true))))
        exec (Executors/newFixedThreadPool 8 tf)
        server (HttpServer/create (InetSocketAddress. ^String bind-host (int port)) 64)]
    (.setExecutor server exec)
    (.createContext server path
                    (reify HttpHandler
                      (handle [_ exch]
                        (try
                          (let [body (with-open [in (.getRequestBody exch)]
                                       (String. (.readAllBytes in) StandardCharsets/UTF_8))
                                cur-mode @mode]
                            (swap! requests inc)
                            (case cur-mode
                              :healthy
                              (let [keys (extract-s3-event-keys body)]
                                (when (seq keys)
                                  (swap! events into keys))
                                (send-response! exch 200 "{\"ok\":true}"))

                              :error-500
                              (send-response! exch 500 "{\"error\":\"injected-sink-500\"}")

                              :blackhole-slow
                              (do
                                (try (Thread/sleep (long slow-delay-ms)) (catch InterruptedException _))
                                (send-response! exch 503 "{\"error\":\"injected-sink-blackhole\"}"))

                              (send-response! exch 503 "{\"error\":\"sink-unavailable\"}")))
                          (catch Throwable _
                            (try (.close exch) (catch Throwable _)))))))
    (.start server)
    (let [actual-port (.getPort (.getAddress server))]
      {:server server
       :executor exec
       :port actual-port
       :url (str "http://" advertise-host ":" actual-port path)
       :mode mode
       :events events
       :requests requests})))

(defn set-mode!
  "Switch the webhook sink between `:healthy`, `:error-500`, and `:blackhole-slow`."
  [sink mode]
  (when-let [m (:mode sink)]
    (reset! m mode)))

(defn delivered-keys
  "Return the set of all S3 object keys received while the sink was healthy."
  [sink]
  (if-let [e (:events sink)]
    (set @e)
    #{}))

(defn stop-sink!
  [sink]
  (when-let [^HttpServer srv (:server sink)]
    (try (.stop srv 0) (catch Throwable _)))
  (when-let [^ExecutorService exec (:executor sink)]
    (try (.shutdownNow exec) (catch Throwable _))))
