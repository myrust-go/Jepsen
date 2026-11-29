(ns rustfs.jepsen.s3-test
  (:require [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.net ConnectException SocketTimeoutException UnknownHostException]
           [software.amazon.awssdk.core.exception SdkClientException]))

(deftest only-pre-connection-sdk-errors-are-definite
  (let [classify (fn [cause] (:class (s3/classify-exception (SdkClientException/create "transport" cause))))]
    (is (= :definite-fail (classify (ConnectException. "connection refused"))))
    (is (= :definite-fail (classify (UnknownHostException. "unresolvable host"))))
    (is (= :indeterminate (classify (SocketTimeoutException. "response timed out"))))))

(deftest error-classification-test
  (testing "404 and NoSuchKey map to :not-found"
    (is (= :not-found (s3/classify-http-status 404 "NoSuchKey")))
    (is (= :not-found (s3/classify-http-status 404 nil))))

  (testing "412 and 409 map to :precondition"
    (is (= :precondition (s3/classify-http-status 412 "PreconditionFailed")))
    (is (= :precondition (s3/classify-http-status 409 "ConditionalRequestConflict"))))

  (testing "400/403/501 map to :definite-fail while 500/503/408/429 map to :indeterminate"
    (is (= :definite-fail (s3/classify-http-status 400 "InvalidArgument")))
    (is (= :definite-fail (s3/classify-http-status 403 "AccessDenied")))
    (is (= :definite-fail (s3/classify-http-status 405 "MethodNotAllowed")))
    (is (= :definite-fail (s3/classify-http-status 501 "NotImplemented")))
    (is (= :definite-fail (s3/classify-http-status nil "NotImplemented")))
    (is (= :indeterminate (s3/classify-http-status 503 "SlowDown")))
    (is (= :indeterminate (s3/classify-http-status 500 "InternalError")))
    (is (= :indeterminate (s3/classify-http-status 408 "RequestTimeout")))
    (is (= :not-modified (s3/classify-http-status 304 "NotModified")))
    (is (= :indeterminate (s3/classify-http-status nil nil)))))

(deftest helpers-test
  (is (= "abc123" (s3/normalize-etag "\"abc123\"")))
  (is (= "abc123" (s3/normalize-etag "abc123")))
  (is (= 64 (count (s3/sha256-hex "rustfs-jepsen")))))

(deftest multipart-part-size-test
  (testing "non-final parts stay at least 5 MiB after the seed prefix is applied"
    (let [part (s3/multipart-part-bytes 7 1 s3/s3-min-part-size)
          tail (s3/multipart-part-bytes 7 2 1024)]
      (is (= s3/s3-min-part-size (alength part)))
      (is (= 1024 (alength tail)))
      (is (= (s3/sha256-hex-chunks [part tail])
             (s3/sha256-hex (byte-array (concat (seq part) (seq tail)))))))))

(deftest strict-edn-and-deterministic-payload-test
  (testing "parse-strict-edn distinguishes valid values from empty 200 bodies and malformed EDN"
    (is (= {:ok? true :value 42} (s3/parse-strict-edn "42")))
    (is (= {:ok? true :value [1 2 3]} (s3/parse-strict-edn "[1 2 3]")))
    (is (false? (:ok? (s3/parse-strict-edn ""))))
    (is (= :empty-200-body (:reason (s3/parse-strict-edn ""))))
    (is (false? (:ok? (s3/parse-strict-edn "nil"))))
    (is (false? (:ok? (s3/parse-strict-edn "{corrupt"))))
    (is (= :malformed-edn (:reason (s3/parse-strict-edn "{corrupt")))))

  (testing "deterministic-payload-bytes produces reproducible non-uniform payloads"
    (let [a (s3/deterministic-payload-bytes 11 16384)
          b (s3/deterministic-payload-bytes 11 16384)
          c (s3/deterministic-payload-bytes 12 16384)]
      (is (= 16384 (alength a)))
      (is (= (s3/sha256-hex a) (s3/sha256-hex b)))
      (is (not= (s3/sha256-hex a) (s3/sha256-hex c))))))
