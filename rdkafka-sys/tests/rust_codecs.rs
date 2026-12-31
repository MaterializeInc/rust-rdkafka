//! Produces to and consumes from librdkafka's mock cluster with each codec.

#![cfg(feature = "rust-codecs")]

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;
use std::time::{Duration, Instant};

use rdkafka_sys::*;

// The bindings do not cover rdkafka_mock.h.
extern "C" {
    fn rd_kafka_handle_mock_cluster(rk: *const rd_kafka_t) -> *mut c_void;
    fn rd_kafka_mock_cluster_bootstraps(cluster: *const c_void) -> *const c_char;
}

const MESSAGES: usize = 2000;

fn payload(i: usize) -> Vec<u8> {
    format!(
        "{{\"id\": {}, \"payload\": \"{}\"}}",
        i,
        "abc".repeat(i % 300)
    )
    .into_bytes()
}

unsafe fn client(kind: rd_kafka_type_t, config: &[(&str, &str)]) -> *mut rd_kafka_t {
    let conf = rd_kafka_conf_new();
    let mut err = [0 as c_char; 512];
    for (k, v) in config {
        let (k, v) = (CString::new(*k).unwrap(), CString::new(*v).unwrap());
        let res = rd_kafka_conf_set(conf, k.as_ptr(), v.as_ptr(), err.as_mut_ptr(), err.len());
        assert_eq!(res as c_int, 0, "{:?}", CStr::from_ptr(err.as_ptr()));
    }
    let rk = rd_kafka_new(kind, conf, err.as_mut_ptr(), err.len());
    assert!(!rk.is_null(), "{:?}", CStr::from_ptr(err.as_ptr()));
    rk
}

unsafe fn round_trip(codec: &str) {
    let topic = CString::new("t").unwrap();
    let producer = client(
        rd_kafka_type_t::RD_KAFKA_PRODUCER,
        &[
            ("test.mock.num.brokers", "1"),
            ("compression.codec", codec),
            ("linger.ms", "100"),
        ],
    );
    let bootstraps = rd_kafka_mock_cluster_bootstraps(rd_kafka_handle_mock_cluster(producer));
    let bootstraps = CStr::from_ptr(bootstraps).to_str().unwrap().to_owned();

    let rkt = rd_kafka_topic_new(producer, topic.as_ptr(), ptr::null_mut());
    for i in 0..MESSAGES {
        let mut data = payload(i);
        let res = rd_kafka_produce(
            rkt,
            0,
            RD_KAFKA_MSG_F_COPY as c_int,
            data.as_mut_ptr().cast(),
            data.len(),
            ptr::null(),
            0,
            ptr::null_mut(),
        );
        assert_eq!(res, 0);
    }
    assert_eq!(rd_kafka_flush(producer, 30_000) as c_int, 0);

    let consumer = client(
        rd_kafka_type_t::RD_KAFKA_CONSUMER,
        &[("bootstrap.servers", &bootstraps), ("group.id", "g")],
    );
    rd_kafka_poll_set_consumer(consumer);
    let partitions = rd_kafka_topic_partition_list_new(1);
    // Offset -2 is the beginning of the partition.
    (*rd_kafka_topic_partition_list_add(partitions, topic.as_ptr(), 0)).offset = -2;
    assert_eq!(rd_kafka_assign(consumer, partitions) as c_int, 0);
    rd_kafka_topic_partition_list_destroy(partitions);

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut received = 0;
    while received < MESSAGES {
        assert!(Instant::now() < deadline, "{}: got {}", codec, received);
        let msg = rd_kafka_consumer_poll(consumer, 100);
        if msg.is_null() {
            continue;
        }
        assert_eq!((*msg).err as c_int, 0, "{}", codec);
        let data = std::slice::from_raw_parts((*msg).payload.cast::<u8>(), (*msg).len);
        assert_eq!(data, &payload(received)[..], "{}", codec);
        rd_kafka_message_destroy(msg);
        received += 1;
    }

    rd_kafka_consumer_close(consumer);
    rd_kafka_destroy(consumer);
    rd_kafka_topic_destroy(rkt);
    rd_kafka_destroy(producer);
}

#[test]
fn mock_cluster_round_trip() {
    for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
        unsafe { round_trip(codec) }
    }
}
