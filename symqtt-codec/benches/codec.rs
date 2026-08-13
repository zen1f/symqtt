use bytes::{Bytes, BytesMut};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use symqtt_codec::QoS;
use symqtt_codec::v3;
use symqtt_codec::v5;

fn make_v3_publish(payload_size: usize) -> v3::Packet {
    let publish = v3::Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "sensor/temperature/room1".to_owned(),
        pkid: Some(42),
        payload: Bytes::from(vec![0xAB; payload_size]),
    };
    v3::Packet::Publish(publish)
}

fn make_v5_publish(payload_size: usize) -> v5::Packet {
    let publish = v5::Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "sensor/temperature/room1".to_owned(),
        pkid: Some(42),
        properties: v5::PublishProperties::default(),
        payload: Bytes::from(vec![0xAB; payload_size]),
    };
    v5::Packet::Publish(publish)
}

fn make_v3_connect() -> v3::Packet {
    let connect = v3::Connect {
        clean_session: true,
        keep_alive: 60,
        client_id: "symqtt-bench-client-001".to_owned(),
        will: Some(v3::Will {
            topic: "clients/disconnected".to_owned(),
            message: Bytes::from_static(b"offline"),
            qos: QoS::AtLeastOnce,
            retain: true,
        }),
        username: Some("user".to_owned()),
        password: Some(Bytes::from_static(b"password123")),
    };
    v3::Packet::Connect(connect)
}

fn make_v5_connect() -> v5::Packet {
    let connect = v5::Connect {
        clean_start: true,
        keep_alive: 60,
        properties: v5::ConnectProperties {
            session_expiry_interval: Some(3600),
            receive_maximum: Some(65535),
            maximum_packet_size: Some(1_048_576),
            topic_alias_maximum: Some(100),
            ..Default::default()
        },
        client_id: "symqtt-bench-client-001".to_owned(),
        will: None,
        username: Some("user".to_owned()),
        password: Some(Bytes::from_static(b"password123")),
    };
    v5::Packet::Connect(connect)
}

fn make_v3_subscribe(filter_count: usize) -> v3::Packet {
    let filters = (0..filter_count)
        .map(|i| v3::SubscribeFilter {
            topic: format!("devices/+/sensors/{i}/data"),
            qos: QoS::AtLeastOnce,
        })
        .collect();
    let subscribe = v3::Subscribe { pkid: 1, filters };
    v3::Packet::Subscribe(subscribe)
}

fn make_v5_subscribe(filter_count: usize) -> v5::Packet {
    let filters = (0..filter_count)
        .map(|i| v5::SubscribeFilter {
            topic: format!("devices/+/sensors/{i}/data"),
            qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: v5::RetainHandling::SendAtSubscribe,
        })
        .collect();
    let subscribe = v5::Subscribe {
        pkid: 1,
        properties: v5::SubscribeProperties::default(),
        filters,
    };
    v5::Packet::Subscribe(subscribe)
}

/// Pre-encode a packet and return the wire bytes for decode benchmarks
fn encode_to_bytes(packet: &v3::Packet) -> BytesMut {
    let mut buf = BytesMut::with_capacity(256);
    packet.encode(&mut buf).unwrap();
    buf
}

fn encode_to_bytes_v5(packet: &v5::Packet) -> BytesMut {
    let mut buf = BytesMut::with_capacity(256);
    packet.encode(&mut buf).unwrap();
    buf
}

fn bench_v3_publish_encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("v3/publish/encode");
    for size in [0, 64, 1024, 65536] {
        let packet = make_v3_publish(size);
        group.throughput(Throughput::Bytes((size + 30) as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &packet, |b, pkt| {
            let mut buf = BytesMut::with_capacity(size + 64);
            b.iter(|| {
                buf.clear();
                pkt.encode(&mut buf).unwrap();
            });
        });
    }
    group.finish();
}

fn bench_v3_publish_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("v3/publish/decode");
    for size in [0, 64, 1024, 65536] {
        let packet = make_v3_publish(size);
        let wire = encode_to_bytes(&packet);
        group.throughput(Throughput::Bytes(wire.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &wire, |b, data| {
            b.iter(|| {
                let mut copy = data.clone();
                v3::Packet::decode(&mut copy).unwrap().unwrap();
            });
        });
    }
    group.finish();
}

fn bench_v5_publish_encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("v5/publish/encode");
    for size in [0, 64, 1024, 65536] {
        let packet = make_v5_publish(size);
        group.throughput(Throughput::Bytes((size + 30) as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &packet, |b, pkt| {
            let mut buf = BytesMut::with_capacity(size + 64);
            b.iter(|| {
                buf.clear();
                pkt.encode(&mut buf).unwrap();
            });
        });
    }
    group.finish();
}

fn bench_v5_publish_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("v5/publish/decode");
    for size in [0, 64, 1024, 65536] {
        let packet = make_v5_publish(size);
        let wire = encode_to_bytes_v5(&packet);
        group.throughput(Throughput::Bytes(wire.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &wire, |b, data| {
            b.iter(|| {
                let mut copy = data.clone();
                v5::Packet::decode(&mut copy).unwrap().unwrap();
            });
        });
    }
    group.finish();
}

fn bench_v3_connect(c: &mut Criterion) {
    let mut group = c.benchmark_group("v3/connect");
    let packet = make_v3_connect();
    let wire = encode_to_bytes(&packet);

    group.bench_function("encode", |b| {
        let mut buf = BytesMut::with_capacity(128);
        b.iter(|| {
            buf.clear();
            packet.encode(&mut buf).unwrap();
        });
    });

    group.bench_function("decode", |b| {
        b.iter(|| {
            let mut copy = wire.clone();
            v3::Packet::decode(&mut copy).unwrap().unwrap();
        });
    });
    group.finish();
}

fn bench_v5_connect(c: &mut Criterion) {
    let mut group = c.benchmark_group("v5/connect");
    let packet = make_v5_connect();
    let wire = encode_to_bytes_v5(&packet);

    group.bench_function("encode", |b| {
        let mut buf = BytesMut::with_capacity(128);
        b.iter(|| {
            buf.clear();
            packet.encode(&mut buf).unwrap();
        });
    });

    group.bench_function("decode", |b| {
        b.iter(|| {
            let mut copy = wire.clone();
            v5::Packet::decode(&mut copy).unwrap().unwrap();
        });
    });
    group.finish();
}

fn bench_v3_subscribe(c: &mut Criterion) {
    let mut group = c.benchmark_group("v3/subscribe");
    for count in [1, 8, 32] {
        let packet = make_v3_subscribe(count);
        let wire = encode_to_bytes(&packet);

        group.bench_with_input(BenchmarkId::new("encode", count), &packet, |b, pkt| {
            let mut buf = BytesMut::with_capacity(wire.len() + 32);
            b.iter(|| {
                buf.clear();
                pkt.encode(&mut buf).unwrap();
            });
        });

        group.bench_with_input(BenchmarkId::new("decode", count), &wire, |b, data| {
            b.iter(|| {
                let mut copy = data.clone();
                v3::Packet::decode(&mut copy).unwrap().unwrap();
            });
        });
    }
    group.finish();
}

fn bench_v5_subscribe(c: &mut Criterion) {
    let mut group = c.benchmark_group("v5/subscribe");
    for count in [1, 8, 32] {
        let packet = make_v5_subscribe(count);
        let wire = encode_to_bytes_v5(&packet);

        group.bench_with_input(BenchmarkId::new("encode", count), &packet, |b, pkt| {
            let mut buf = BytesMut::with_capacity(wire.len() + 32);
            b.iter(|| {
                buf.clear();
                pkt.encode(&mut buf).unwrap();
            });
        });

        group.bench_with_input(BenchmarkId::new("decode", count), &wire, |b, data| {
            b.iter(|| {
                let mut copy = data.clone();
                v5::Packet::decode(&mut copy).unwrap().unwrap();
            });
        });
    }
    group.finish();
}

/// Publish throughput: encode N packets back-to-back then decode the entire stream
fn bench_publish_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("throughput/publish");
    let payload_size = 256;
    let batch_sizes = [100, 1000, 10000];

    for &batch in &batch_sizes {
        let packet = make_v3_publish(payload_size);

        // Pre-build the wire stream for decode throughput
        let mut stream = BytesMut::with_capacity(batch * (payload_size + 64));
        for _ in 0..batch {
            packet.encode(&mut stream).unwrap();
        }
        let total_bytes = stream.len() as u64;

        group.throughput(Throughput::Bytes(total_bytes));
        group.bench_with_input(BenchmarkId::new("encode", batch), &packet, |b, pkt| {
            let mut buf = BytesMut::with_capacity(total_bytes as usize);
            b.iter(|| {
                buf.clear();
                for _ in 0..batch {
                    pkt.encode(&mut buf).unwrap();
                }
            });
        });

        group.throughput(Throughput::Bytes(total_bytes));
        group.bench_with_input(BenchmarkId::new("decode", batch), &stream, |b, data| {
            b.iter(|| {
                let mut copy = data.clone();
                while !copy.is_empty() {
                    v3::Packet::decode(&mut copy).unwrap().unwrap();
                }
            });
        });
    }
    group.finish();
}

fn bench_pingreq(c: &mut Criterion) {
    let mut group = c.benchmark_group("v3/pingreq");
    let packet = v3::Packet::PingReq(v3::PingReq);
    let wire = encode_to_bytes(&packet);

    group.bench_function("encode", |b| {
        let mut buf = BytesMut::with_capacity(4);
        b.iter(|| {
            buf.clear();
            packet.encode(&mut buf).unwrap();
        });
    });

    group.bench_function("decode", |b| {
        b.iter(|| {
            let mut copy = wire.clone();
            v3::Packet::decode(&mut copy).unwrap().unwrap();
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_v3_publish_encode,
    bench_v3_publish_decode,
    bench_v5_publish_encode,
    bench_v5_publish_decode,
    bench_v3_connect,
    bench_v5_connect,
    bench_v3_subscribe,
    bench_v5_subscribe,
    bench_publish_throughput,
    bench_pingreq,
);
criterion_main!(benches);
