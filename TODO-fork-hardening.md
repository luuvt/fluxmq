# TODO: cứng hoá bản fork (học từ EMQX)

Viết 2026-12-06, base fork main `d3ec6e405`. Mục tiêu: **giữ và cải thiện fluxmq bản fork**, KHÔNG chuyển
sang EMQX. EMQX chỉ dùng làm mốc so sánh: lấy những chỗ nó làm tốt hơn đưa vào fork, ưu tiên theo sự cố đã
gặp trên prod aiot_cloud. Bảng so sánh ưu/nhược hai chiều ở mục "So sánh fluxmq fork vs EMQX".

Quy ước:
- Mỗi mục có **Bối cảnh** (vì sao), **Việc** (checklist), **Xong khi** (tiêu chí đo được), **Test**.
- Test nặng (race, integration, bench) chạy trên testvm, không chạy trên prod-radio.
- Comment code tiếng Anh, 1 dòng; lý do/số đo để trong commit message.
- Mọi thay đổi chạm wire/layout đĩa phải qua mục P2-5 (tương thích).

Thứ tự đề xuất: P0-1 → P0-2 → P1-3 → P2-4 → P2-5 → P2-6 → P3. P4 (500K–1M) chỉ khi có nhu cầu quy mô; đo etcd trước.

---

> **12-09:** PR #9–#21 đã merge vào main (f8b34b359; #21 sửa smoke config). Gộp thử trước: `go test -race ./...` 71/71 PASS, lint 0. **Chưa deploy prod** — 12-09 user dời deploy (nginx d3914c7 trước, rồi fluxmq f8b34b359) sang đêm; aiot_cloud không cần sửa gì (đã rà).

## Tình trạng hiện tại (đọc trước)

| Mặt | Hiện có trong fork | So với EMQX |
|---|---|---|
| Metrics | `server/otel/metrics.go`: 13 chỉ số chung (connections, messages, bytes, sessions…), chỉ **đẩy OTLP**. Prod không bật (`metrics_enabled` không có trong configmap), cụm không có Prometheus/collector → **prod không có metrics broker nào** | Prometheus pull sẵn, metrics theo client/topic, slow subscriber, trace theo clientid |
| Profiling | pprof phải build nhánh riêng (`debug/heap-pprof`, đã xoá 12-05) | Có sẵn công cụ chẩn đoán runtime |
| Giới hạn MQTT | `max_inflight_messages 1000`, `max_send_queue_size 1000`, `max_offline_queue_size 10000`, `inflight_overflow`, `ratelimit` connection/message/subscribe | Tương đương + force_shutdown theo mqueue/heap từng tiến trình client |
| Giới hạn AMQP | `prefetchCount == 0` → `shouldQueueDelivery` trả false → **không giới hạn unacked** (`amqp/broker/channel.go` ~913). Gốc sự cố OOM 11-08 (consumer không Ack). Chỉ auto-commit có trần 4096 | Không áp dụng (EMQX không có AMQP) — nhưng nguyên tắc "mọi bộ đệm đều có trần" |
| RAM/kết nối | Bench 09-26: 2 GiB OOM ~13K conn/node (~150 KB/conn, gồm cả queue); 09-28: 50K/3 node pass với 3 GiB + GOMEMLIMIT, CPU node1 cao do GC | Vài KB/conn (theo công bố EMQX) |
| Session/redeliver | t13 (12-05): trùng R1 365/batch (0af40d6: 730). Queue raft-replicated giao lại hết khi reconnect | Durable session trên đĩa, chuyển node không trùng hàng loạt |
| Nâng cấp | d3ec6e4 đổi layout đĩa một chiều (83b95a737) → cần initContainer backup + restore | Dữ liệu có version, cluster chạy lẫn bản khi rolling |
| Cluster | etcd cho metadata; mỗi lần restart 1 node: etcd timeout ~5s, device-control báo lỗi vài giây. 3 pod cùng 1 máy prod-radio | Mria core/replicant, node replicant chết không ảnh hưởng metadata |

Điểm fork **nên giữ**: MQTT + AMQP + queue/consumer group trong một broker; Apache 2.0; Go, tự sửa và
deploy nhanh; queue replicate qua raft.

---

## So sánh fluxmq fork vs EMQX (ưu/nhược)

Mục đích: biết fork đang thua ở đâu để sửa, và thắng ở đâu để giữ. Số liệu EMQX lấy theo tài liệu/công bố
của họ, chưa tự đo; điều khoản giấy phép EMQX cần đọc lại bản mới nhất trước khi trích dẫn ra ngoài.

### Fork hơn EMQX (giữ nguyên, không đánh đổi khi sửa)

| Điểm | fluxmq fork | EMQX |
|---|---|---|
| Giao thức cho backend | MQTT + AMQP 0.9.1 + AMQP 1.0 trong một broker; 21 service aiot_cloud dùng AMQP/queue | Chỉ MQTT (+ gateway CoAP/LwM2M/STOMP…); không có AMQP → phải thêm RabbitMQ/Kafka |
| Queue bền + consumer group | Queue log trên đĩa, consumer group có cursor, replay, replicate qua raft | Shared subscription ($share) không có log/replay; durable session mới có ở bản 5.x, không thay được queue cho backend |
| Kiến trúc tổng | 1 hệ thống cho cả loa và service → ít thành phần vận hành | Cần thêm broker queue riêng cho service → thêm 1 cụm phải vận hành |
| Ngôn ngữ/đội | Go, cùng stack aiot_cloud; tự sửa và deploy trong ngày (c8f0155, 0af40d6, 8b71265, 889ac58) | Erlang/OTP; đội không có người đọc/sửa được, lỗi phải chờ upstream |
| Giấy phép | Apache 2.0, fork tự do | Bản mở chuyển dần sang BSL (từ 5.9, 2025) — cần kiểm điều khoản cluster/thương mại |
| Tài nguyên tối thiểu | 1 binary, RAM khởi động thấp, chạy vừa 3 pod trên 1 máy prod-radio | Runtime BEAM + Mria/RocksDB, khởi điểm RAM cao hơn, cấu hình nhiều hơn |
| Kiểm soát hành vi | Ngữ nghĩa giao message (ErrClientNotConnected, stale-owner settle…) chỉnh đúng nhu cầu aiot_cloud | Hành vi cố định theo sản phẩm, chỉ chỉnh qua config/plugin |

### EMQX hơn fork (việc cần làm) → mục TODO tương ứng

| Điểm EMQX làm tốt | Fork hiện tại | Hậu quả đã gặp | Mục |
|---|---|---|---|
| Prometheus pull, metrics theo client/topic, slow subscriber, trace theo clientid | Chỉ OTLP push, prod không bật → không có metrics | Rò unacked/replication kẹt phát hiện muộn (09–11) | P0-1 |
| Mọi hàng đợi theo client có trần + force_shutdown khi quá mqueue/heap | AMQP prefetch 0 = unacked vô hạn | OOM 11-08, rò ~110 MiB/ngày 11-23 | P0-2 |
| Bảo vệ quá tải toàn node (olp, từ chối kết nối mới khi tải cao) | Không có, chỉ chờ OOM | Node chết hẳn thay vì suy giảm | P0-2 |
| RAM vài KB/kết nối idle, hàng triệu conn/cụm | ~150 KB/conn (gồm queue) | 2 GiB OOM ~13K/node; 50K cần 3–4 GiB/node, GC ngốn CPU | P1-3 |
| Durable session, takeover giữa node không trùng hàng loạt | Rolling vẫn trùng (t13 R1 365/batch); queue replicated giao lại hết khi reconnect | Xử lý trùng phía service | P2-4 |
| Test chaos/hiệu năng là một phần quy trình release | t13/t30/tbr nằm ngoài repo, chạy tay trên testvm | Mỗi đợt nâng mất 1–2 ngày kiểm lại | P2-4 |
| Dữ liệu có version, rolling upgrade lẫn bản | d3ec6e4 đổi layout một chiều, bản cũ chạy data mới thì hỏng im lặng | Rollback cần backup + initContainer restore | P2-5 |
| Mria core/replicant, metadata không chặn đường nóng; dừng node có drain/evacuation | etcd timeout ~5 s mỗi lần restart node; SIGTERM cắt ngang | device-control lỗi vài giây mỗi lần rolling | P2-6 |
| Authn/authz plugin (JWT, HTTP, DB), ACL theo topic | Cấu hình auth đơn giản | Chưa cần đến khi mở MQTT 1883 cho ESP32 | P3 |
| Dashboard quản trị (client, subscription, trace) | Console upstream (Svelte) còn sơ sài cho queue | Điều tra bằng script | P3 |

### Điểm EMQX có nhưng fork KHÔNG làm

- Rule engine / data bridge: aiot_cloud đã có timescale-writer + re.
- Gateway CoAP/LwM2M/STOMP, cluster đa vùng: chưa có nhu cầu.
- MQTT over QUIC: chỉ xem lại nếu rớt phiên 4G do giao thức (hiện là nhà mạng cắt phiên 24h).

Nguyên tắc: mỗi cải tiến không được làm mất các điểm ở bảng "Fork hơn EMQX" (vd không tách queue ra khỏi
broker, không thêm phụ thuộc hạ tầng mới bắt buộc).

---

## P0-1. Observability: Prometheus pull + pprof theo config

**Bối cảnh.** Mọi sự cố 09–11 (rò unacked, replication kẹt, OOM) đều phát hiện muộn, điều tra bằng
`kubectl top` + script tự viết (`deploy_aiot/docker/k8s/scripts/fluxmq-queue-snapshot.py`). Prod không có
collector OTLP nên metrics hiện có là vô dụng.

**Việc.** Code xong 12-07 trên nhánh `feat/p0-1-prometheus` (từ main 0351baf66). Còn race toàn bộ, lint,
smoke trên cụm 3 node rồi mới commit/PR. Có 3 chỗ làm khác dự kiến ban đầu:
- [x] `/metrics` dạng Prometheus trên cổng health (8081), bật bằng `server.metrics_prometheus: true`.
      **Khác dự kiến:** dùng `prometheus/client_golang` với collector đọc trạng thái lúc scrape
      (`server/metrics`), không dùng exporter OTel. Như vậy đường xử lý message không phải gắn thêm đo
      đếm, và metrics độc lập với OTLP.
- [x] Queue: `queue_head_offset`/`queue_tail_offset`/`queue_messages{queue}`;
      `group_lag`/`group_committed_offset`/`group_pending`/`group_consumers{queue,group}`.
      Không có nhãn clientid.
- [~] Redelivery: `queue_operations_total{op}` (claim, steal, ack, nack, reject, dead_letter,
      dead_letter_failure), `queue_poison_pending{destination}`, `queue_pel_high_water`,
      `queue_capture_errors_total`. Lấy từ `consumer.Metrics` có sẵn. **Chưa có:** nhãn theo queue,
      và `queue_route_errors_total`.
- [x] AMQP 0.9.1: connections, channels, consumers, messages/bytes, **`amqp_unacked`** (dấu hiệu sự cố 11-08),
      `amqp_pending`, `amqp_pending_bytes`.
- [~] Runtime và cluster:
  - đã có: `go_*`, `process_*`, `cluster_nodes{healthy}`, `cluster_etcd_leader`, và theo từng group
    `raft_leader`, `raft_state`, `raft_term`, `raft_commit_index`, `raft_applied_index`,
    `raft_fsm_pending`, `raft_last_contact_seconds`, `raft_peers`;
  - **chưa có:** `raft_apply_latency_seconds`. `etcd_request_duration_seconds` có ở PR #24.
- [x] MQTT:
  - `mqtt_qos0_dropped_total`;
  - `mqtt_qos_dropped_total`: với `inflight_overflow: 1` (prod), khi cả quota lẫn pending queue đều đầy,
    QoS 1/2 trước đây bị **bỏ im lặng**;
  - `mqtt_pending_deferred_total`, `mqtt_offline_overflow_total{action=evicted|rejected}`;
  - `mqtt_slow_consumer_disconnects_total{reason=send_queue|inflight}`;
  - `mqtt_overload_rejects_total`, `memory_overloaded`;
  - chưa có gauge tổng offline queue.
- [x] pprof: **khác dự kiến**, mở listener riêng qua `server.pprof_addr` (vd `127.0.0.1:6060`, rỗng = tắt);
      cảnh báo khi bind ra ngoài loopback.
- [x] Trace theo clientid: `GET/POST/DELETE /api/v1/trace` trên admin API (8082).
  - Mỗi packet ghi một dòng `mqtt_trace` mức **INFO**, vì prod chạy log level info.
  - Không ghi payload/username/password; có test bảo đảm điều này, vì `String()` của CONNECT có in mật khẩu.
  - Tối đa 16 client, 30 phút; tự gắn lại khi client reconnect; chỉ trên node đang giữ kết nối.
- [x] Phía aiot_cloud: deploy_aiot nhánh `feat/prometheus-fluxmq` (42e2d3e, chưa apply).
  - Gồm 1 Prometheus nhỏ và 9 rule: unacked, lag, group mất consumer, watermark, mất tin MQTT,
    slow consumer, raft không leader, raft apply chậm, target down.
  - Chưa có Alertmanager/mail.

**Xong khi.** `curl <cổng admin>/metrics` trên pod trả đủ các nhóm trên; lag group `m`/`events` đọc được không
cần script; overhead CPU < 2% ở bench 10K (so với tắt).

**Test.** Unit cho collector queue (lag/unacked đúng sau publish/ack/nack); integration: tạo group, giữ
message không ack → `fluxmq_consumer_unacked` tăng; bench 10K có/không metrics.

**Ghi chú phía aiot_cloud.** Cụm chưa có Prometheus → kèm theo cần: scrape đơn giản (CronJob ghi vào
Timescale, hoặc 1 Prometheus nhỏ) + cảnh báo lag/unacked/RAM qua mail như CronJob disk-alert.

---

## P0-2. Mọi bộ đệm đều có trần (chống rò + quá tải)

**Bối cảnh.** OOM 11-08: consumer AMQP không Ack, `ch.unacked` tăng vô hạn vì `prefetchCount == 0`
nghĩa là "không giới hạn". 11-23 rò chuyển sang fluxmq-1 do device-registry chưa AutoAck: ~110 MiB/ngày.
Broker không tự bảo vệ, chỉ chờ OOM.

**Kết quả rà code (12-06, base `d3ec6e405`).** Mỗi dòng là một cấu trúc giữ message hoặc metadata theo
client/consumer. ✗ = không có trần, ~ = trần gián tiếp hoặc chưa cấu hình được, ✓ = có trần.

| # | Cấu trúc (file) | Trần hiện tại | Khi đầy | Đánh giá |
|---|---|---|---|---|
| A1 | AMQP 0.9.1 `Channel.unacked` map (`amqp/broker/channel.go` ~101, `sendDelivery` ~1000) | prefetch>0: `prefetchCount`. prefetch=0 + stream auto-commit: 4096 (`maxAutoCommitUnacked`, bỏ tag cũ). prefetch=0 + queue thường: gián tiếp bởi PEL 100K/group (A4). **prefetch=0 + pub/sub (exchange/topic, không qua queue): KHÔNG trần** | Không có hành vi, chỉ phình | ✗ — đúng dạng sự cố 11-08 |
| A2 | AMQP 0.9.1 `Channel.pendingDeliveries` (~121, `enqueueDelivery` ~922) | **Không trần.** Nhận vào khi prefetch đầy hoặc client gửi `channel.flow(false)`. Mỗi phần tử **copy cả payload + props** | `deliverMessage` vẫn báo delivered=true → queue/PEL coi là đã giao | ✗ — consumer chậm + prefetch nhỏ = RAM theo tốc độ publish. Queue: gián tiếp bởi PEL 100K × payload (tới ~100 GB lý thuyết với 1 MiB) |
| A3 | `drainPending` (~942) | — | `pendingDeliveries[1:]` giữ mảng nền; khi trả về đầu thì prepend copy cả slice (O(n)) | Hiệu năng/rò nhẹ khi hàng dài |
| A4 | Queue PEL mỗi group (`queue/consumer/manager.go` `claimFromCursor` ~739) | `MaxPELSize` 100 000, **cứng trong code** (`queue/manager.go` ~261), không có khoá config | `ErrPELFull`: group ngừng claim, không log/metrics | ~ — có trần nhưng không chỉnh/quan sát được; 1 consumer treo làm đứng cả group |
| A5 | `prefetchSize` (byte) AMQP 0.9.1 (~1486) | Nhận và lưu nhưng **không áp dụng** | — | ✗ nhỏ |
| A6 | AMQP 1.0 `Link.pending` (`amqp1/broker/link.go` ~41) | Bị chặn bởi link credit do client cấp (uint32, client cấp lớn bao nhiêu cũng nhận) | `credit == 0` → `sendMessage` **return im lặng** (message không giao, không báo lỗi lên trên). Hết `outgoingWindow` sau khi đã trừ credit → mất cả credit lẫn message | ~ — cần kiểm thêm: nghi mất message im lặng ở đường queue (chưa xác nhận, prod không dùng AMQP 1.0 cho queue) |
| M1 | MQTT inflight QoS1/2 (`mqtt/session/sendwindow.go`) | `max_inflight_messages` 1000 (prod) | `inflight_overflow` prod = 1 (queue) → sang M2 | ✓ |
| M2 | MQTT pending mỗi session (`mqtt/session/pending.go`) | `pending_queue_size` 1000 | `push` trả false | ✓ (đếm theo số message, không theo byte) |
| M3 | MQTT kênh gửi mỗi kết nối (`mqtt/connection.go` ~218) | `dataCh` 1000 + `controlCh` 250 | `disconnect_on_full` prod = false (mặc định) → **chặn người gọi** tới khi trống/đóng; `TryWrite` trả `ErrSendQueueFull` | ~ — không có ngắt slow consumer theo thời gian (EMQX force_shutdown) |
| M4 | MQTT offline queue (`storage/messages/queue.go`) | `max_offline_queue_size` 10 000, policy evict (bỏ cũ nhất) | Evict | ~ — theo số message; × `max_sessions` 25 000 × payload ≤1 MiB → không có trần byte toàn broker |
| W1 | Webhook queue (`webhook.queue_size`) | 50 000, drop oldest | Drop | ✓ |
| C1 | Cluster batcher mỗi node (`cluster/batcher.go` ~191) | `queueCap` | — | ✓ (chưa đo khi node đích chậm) |
| G1 | Toàn broker | **Không có** watermark RAM/heap | OOM kill | ✗ |

Phát hiện phụ cho P1-3: M3 cấp phát sẵn kênh 1250 × `sendItem` (24 B) ≈ **30 KB mỗi kết nối** ngay khi
connect, kể cả loa idle → ~20% của ~150 KB/conn đo 09-26.

**Việc.**
- [x] A1 (12-06, `feat/p0-2-consumer-busy` 5c13b953b): prefetch 0 → cắt giữ 4096 tag mới nhất cho cả pub/sub
      (ack pub/sub không settle gì), như stream auto-commit; không chặn giao. Ý ban đầu (trần + ngừng giao):
- [ ] ~~AMQP: trần unacked mặc định khi client không đặt prefetch~~ (không cần nữa): `amqp.default_max_unacked` (gợi ý 10000).
      Vượt trần → ngừng giao cho consumer đó (flow như prefetch đầy), log WARN 1 lần/phút kèm
      clientid/queue/group, tăng `fluxmq_consumer_unacked_capped_total`.
- [~] AMQP: `server.amqp091.unacked_timeout` (như `consumer_timeout` RabbitMQ) — PR #22 (ĐÃ merge
      12-09, 0e7ae3b09): quá hạn → Channel.Close 406, WARN, `fluxmq_amqp_unacked_timeouts_total`. Chỉ tính delivery
      queue không auto-commit (aiot_cloud toàn AutoAck → không bị ảnh hưởng). e2e 3 node 5s: consumer kẹt
      bị đóng sau 5,6 s, consumer còn lại 300/300. Mặc định tắt.
- [x] Rà mọi map/slice `pending`, `inflight`, `unacked` theo consumer → bảng trên (12-06).
- [x] A2+A3 (12-06, nhánh `feat/p0-2-consumer-busy` 2346abb57, chưa push/deploy): trần 1024/16 MiB chỉ
      cho pub/sub + stream auto-commit (queue thường giữ cũ vì PEL đã chặn, từ chối tốn lượt giao → DLQ);
      lỗi `ErrConsumerBusy` + proto `consumer_busy`, engine giữ consumer, stream commit tới offset đầu bị
      từ chối. Ý ban đầu bên dưới:
- [ ] ~~A2: trần `pendingDeliveries` theo số + byte (`amqp.max_pending_deliveries`, gợi ý 1000 / 16 MiB mỗi
      channel). Đầy → `deliverMessage` trả **false** (không nhận) để queue giữ message trong log/PEL thay
      vì copy vào RAM; pub/sub thì drop + đếm metrics. Thay slice bằng ring buffer (sửa luôn A3).
- [x] A4 (12-06, `feat/p0-2-consumer-busy` 4ae1cdba3): `queue_manager.max_pending_entries`, WARN 1 lần/phút/group kèm top consumer; metrics để P0-1. Ý ban đầu: đưa `MaxPELSize` ra config (`queue_manager.max_pel_size`); khi `ErrPELFull` log WARN 1 lần/phút
      kèm queue/group/consumer giữ nhiều pending nhất + metrics `fluxmq_group_pel_full_total`.
- [~] A5: không làm (12-06): RabbitMQ cũng không áp `prefetch_size`; hàng chờ đã trần 16 MiB theo byte (A2). Ý ban đầu: áp `prefetchSize` (byte) hoặc trả lỗi NOT_IMPLEMENTED rõ ràng.
- [x] A6 (12-06, 67b807a4e, PR #8): ĐÃ XÁC NHẬN `DeliverToClient` luôn trả nil → stream commit qua message; nay trả ErrConsumerBusy/ErrClientNotConnected, hoàn credit. Ý ban đầu: kiểm AMQP 1.0 `sendMessage` khi credit=0/hết window: trả lỗi lên delivery engine để message
      ở lại queue; hoàn credit khi `consumeOutgoingWindow` thất bại. Viết test tái hiện trước khi sửa.
- [x] M3 (12-07, 9e45b8515, PR #8): `session.slow_consumer_timeout` — ngắt khi hàng đầy suốt timeout VÀ rút < 1 vòng hàng (consumer nhanh bị bão hoà chỉ drop QoS0, không ngắt); đường giao đều TryWrite nên thực tế không chặn người gọi. Ý ban đầu: khi `send_queue` đầy liên tục > `mqtt.slow_consumer_timeout` (vd 30s) → ngắt
      client (EMQX force_shutdown), thay vì giữ RAM. QoS0 bị drop đếm vào metrics.
- [x] G1 (12-07, 9e45b8515, PR #8): `server.memory_high_watermark`/`memory_low_watermark` theo GOMEMLIMIT, chỉ từ chối CONNECT MQTT (không AMQP: chặn service reconnect làm queue không rút). Ý ban đầu: Trần RAM toàn broker: `server.memory_high_watermark` (vd 80% GOMEMLIMIT). Vượt → từ chối CONNECT
      mới (CONNACK server unavailable / AMQP connection.close 320), ngừng nhận publish QoS0 từ client mới,
      log ERROR. Hết khi xuống dưới 70%. Mục tiêu: suy giảm từ từ thay vì OOM chết cả node.
- [x] M4 (12-06, 383bb3ab2, PR #8): `session.max_offline_queue_bytes` 16 MiB/client. Trần `session.max_expiry_interval` XONG 12-07 (ee97067ac, PR #8: CONNECT/attach/DISCONNECT/v3, báo lại trong CONNACK). Trần byte toàn broker → G1 (watermark). Ý ban đầu: Offline queue: `max_offline_queue_size 10000` × `max_sessions 25000` có thể ~vô hạn RAM nếu
      message lớn → thêm trần theo byte toàn broker `session.max_offline_bytes_total`.

**Xong khi.** Kịch bản tái hiện 11-08 (consumer AMQP không Ack, publish 1000 msg/s) chạy 1 giờ trên
testvm: RAM broker phẳng, consumer bị chặn/đóng đúng cấu hình, các group khác không ảnh hưởng.

**Test.** `integration/` thêm: no-ack consumer, slow MQTT subscriber (đọc socket chậm), memory watermark
(giả lập bằng GOMEMLIMIT nhỏ). Race toàn bộ.

**Soak 12-07 (testvm `~/work/s1207.sh`, PR #8 đã merge → main 0351baf66).**
- Tái hiện 11-08 (một consumer AMQP không ack, một consumer prefetch 10, một consumer khoẻ):
  d3ec6e4 rò +4,1 MiB/phút; 0351baf +0,55 MiB/phút trong 60 phút. Cả hai 0 restart, 0 ERROR.
- t13, t30×3, soak 60', t2: ĐẠT.
- bench 10K: cuối cùng đủ 10000/10000. Nhưng trong lúc ramp, connect chậm (p50 4–12 s, 8522 lần quá
  timeout), trong khi bản cũ 12-05 ramp 500 conn/s, 0 lỗi. Đang chạy A/B để xác minh.
- Deploy: deploy_aiot nhánh `chore/fluxmq-0351baf` (runbook `docs/UPGRADE-fluxmq-0351baf.md`).
  - Khoá config mới được chèn trong initContainer, không đưa vào configmap, vì d3ec6e4 nạp config
    `KnownFields(true)`: gặp khoá lạ là không khởi động.

**Phát hiện: `cluster.transport.route_batch_max_delay: 50ms` ở prod** (chép từ mẫu
`deployments/cluster`; code mặc định 5 ms).
- AMQP pub/sub tới subscriber ở node khác đi `RoutePublish` QoS1 → `forwardBatcher.Enqueue` chờ flush.
  Một publisher tuần tự không bao giờ lấp đầy lô, nên mỗi tin chờ trọn 50 ms → ~20 tin/s mỗi kết nối.
- aiot_cloud `PublishMQTT` (downlink loa) và `m/...` đi đường này.
- Đo 0351baf:

  | | 50 ms | 5 ms |
  |---|---|---|
  | Publisher | ~56 tin/s, đứng từng đợt 30 s | ~190 tin/s |
  | Consumer nhận | 86% | 100% |
  | Publisher mất kết nối (heartbeat timeout, mất tin trong buffer) | 8 lần | 0 lần |

- [ ] Prod: đổi 5 ms (đề xuất gộp vào lần nâng 0351baf).
- [x] Code (PR #17, đo testvm: publisher tuần tự 50ms 19 → 2153 tin/s, 16 song song 309 → 337): `route_batch_flush_when_idle`; batcher "flush ngay khi không có lô nào đang bay" để publisher tuần tự chỉ tốn RTT.
  Đụng thiết kế `TestNodeBatcherFlushBySize`/`ByDelay`, nên làm thành tuỳ chọn.
- [x] Sửa mẫu `deployments/cluster/config/*.yaml` về 5 ms (main: 5ms + flush_when_idle).

---

## P1-3. Giảm RAM mỗi kết nối

**Bối cảnh.** ~150 KB/conn ở 2 GiB (09-26) → muốn 50K loa/3 node phải 3–4 GiB/node và GC chiếm CPU
(node1 09-28). Firmware loa giữ kết nối lâu, ít traffic → đa phần RAM là chi phí "giữ chỗ".

**Việc.**
- [x] **12-09 đo 100K conn trên 1 node** (4d41c81, không cluster/etcd, TCP thường như sau nginx, host network,
      testvm 8 CPU, script `~/work/b100k.sh`): kết nối hết 112 s, 0 lỗi.
      | | heap_inuse | RSS | goroutine | CPU |
      |---|---|---|---|---|
      | idle (keepalive 60 s) | 1,1 GB = 11 KB/conn | 3,0 GB = 30,7 KB/conn | 200K (2/conn) | 75% 1 core |
      | báo cáo 30 s (~2,3–3,3K tin/s, puback p50 1 ms, p99 130 ms) | 1,1–1,5 GB | 4,1 GB = 39,7 KB/conn | 200K | 88% 1 core |
      Heap sống sau GC 621 MB = 6,2 KB/conn: NewConnection 107 MB, session.New 83, badger arena 83,
      AddSubscription 49 + trie 51, sendQueue 60. RSS ≈ 2,5× heap → phần lớn là stack 2 goroutine/conn
      (reader chờ read + sendLoop) → gộp goroutine/keepalive là đòn bẩy lớn nhất. CPU idle ≈ 0,75 core/100K
      (PINGREQ ~1,7K/s + timer deadline). Ngoại suy 1 node: 500K ≈ 15–20 GB RSS, ~4 core idle.
      Cụm (etcd) đắt hơn: trước đây ~51 KB heap/conn qua nginx 3 node.
- [x] (xong bằng bench 100K 12-09 ở trên) Đo trước, sửa sau: bench 10K/20K conn idle trên testvm (CPU `host`), `pprof heap` + `inuse_space`
      theo hàm, chia: bộ đệm đọc/ghi, goroutine stack, session struct, subscription trie, queue state.
      Ghi bảng kết quả vào mục này.
- [x] 12-08 PR #13 (xếp trên #11): bộ đệm ghi từ pool (80ea65e78) + hàng đợi gửi lớn dần (610dc7ed2).
      Heap/conn idle 119 → 51 KB; 50K qua nginx RAM node ~2,07 → ~1,3 GiB, CPU/độ trễ như cũ. Còn lại:
      stack 2 goroutine/conn (~13 KB), heap ~51 KB rải nhiều chỗ nhỏ.
- [x] (gộp vào dòng trên) Bộ đệm đọc/ghi: không giữ `bufio.Reader/Writer` cố định cho conn idle — dùng `sync.Pool` lấy khi
      có dữ liệu, trả khi rảnh (kiểu "lazy buffer").
- [x] Goroutine/conn: **PR #25 ĐÃ merge (f08e8e646, 12-09), chưa deploy.** sendLoop chỉ chạy khi có gói
      (idle còn 1 goroutine/conn); vòng đọc thức 1 s chỉ khi có tin in-flight, không thì 10 s; Shutdown
      đánh thức vòng đọc. 100K/1 node: idle RSS 3,0→2,4 GB, CPU 75%→21% core; tải 3,3K tin/s CPU 88%→33%,
      puback p99 hết gai 130–260 ms. Còn lại: stack goroutine đọc (~8 KB/conn) — chỉ bỏ được bằng
      netpoll/epoll (đổi kiến trúc, chưa làm). Keepalive không cần timer wheel: dùng read deadline sẵn có.
- [x] (#13, 610dc7ed2: hàng đợi gửi lớn dần) `max_send_queue_size 1000`: ĐÃ XÁC NHẬN (rà P0-2, M3) kênh `dataCh`+`controlCh` cấp sẵn 1250 ×
      24 B ≈ 30 KB/conn. Đổi sang hàng đợi tăng dần (slice/ring + cond hoặc kênh nhỏ + overflow) giữ nguyên
      ngữ nghĩa chặn/ErrSendQueueFull; đo lại heap/conn ở 20K idle.
- [ ] (12-10: chưa làm, cần heap profile 100K trước — RAM đã 24–40 KiB/conn) Session/subscription: intern chuỗi topic/clientid lặp lại; xem lại cấu trúc lưu subscription
      wildcard của loa (mỗi loa vài topic giống mẫu).
- [x] (PR #33, 12-10: tự đặt 85% memory.max cgroup khi chưa có GOMEMLIMIT; không đặt cứng trong Dockerfile) Cân nhắc `GOGC`/`GOMEMLIMIT` mặc định trong Dockerfile/manifest theo kết quả đo (09-28: GOMEMLIMIT
      sát limit làm GC dày → CPU cao).

**Xong khi.** Conn idle ≤ 30 KB (đo `heap_inuse / conn` ở 20K); bench 50K qua nginx pass với 2 GiB/node;
CPU GC ở trạng thái ổn định < 20% một core.

**Test.** Bench `benchmarks/` + script 50K hiện có (aiot_cloud `device-bench`); so heap trước/sau trong
commit message.

---

## P2-4. Giao lại/trùng message và session bền

**Bối cảnh.** t13 (rolling) vẫn trùng R1 365/batch; queue replicated giao lại hết khi reconnect (có cả
ở 0af40d6); lỗi "giao cho consumer đang tắt" (c8f0155) từng làm mất message. Hiện kiểm bằng tay t13/t30.

**Việc.**
- [x] ~~Commit cursor dày hơn~~ — **12-09: không cần.** Auto-commit ghi `cursor` (vị trí giao) ra file
      mỗi lần giao, restart đọc `cursor`; `committed` (5 s/lần) chỉ dùng cho lag + mốc xoá log. Group ack
      tay cập nhật `committed` mỗi ack. Đo (runner GitHub, PR #23): node-restart 5 vòng + rolling
      d3ec6e4→main: trùng 0, mất 0 ở mọi consumer.
- [x] ~~Queue replicated giao lại hết khi reconnect~~ — **12-08: KHÔNG phải bug broker, do test dựng
      sai.** Queue `replication` trong t13/t30/tbr không có trong config → tự tạo khi publish = **classic,
      không replicate** (GetQueueInfo: chỉ node2 có dữ liệu, node1 "queue not found"). fqtest sub không
      `-manual` → không bao giờ ack; auto-commit chỉ áp dụng cho stream (`isAutoCommitStream`) → kết nối
      lại thì nhận lại MỌI message chưa ack (đúng AMQP). Bằng chứng: R1/R3 `off=0`, lần trùng = toàn bộ 1..N
      ngay sau reconnect. Prod không có queue replicated (events/writers/alarms/m đều stream per-node).
      Bộ `tests/chaos/` (nhánh `test/chaos-harness`) khai `replication` = stream raft rf3 sync.
      Thêm: fqtest cũ không redial kênh confirm → sau khi node publisher bị restart mọi publish fail
      (t13 s1207 chỉ 590/1500 + 365/1500 được xác nhận) — đã sửa trong bản repo.
- [~] Đưa t13/t30/tbr vào repo `tests/chaos/` (12-08, PR #16 — chạy testvm 12-08: node-restart, rolling-upgrade rb→p13b, upgrade-rollback 0af40d6⇄p13b đều PASS, mất 0 trùng 0):
      `rolling-upgrade.sh`, `node-restart.sh`, `upgrade-rollback.sh`, `check.py` (mất = 0 → FAIL),
      `make chaos [CHAOS_OLD=]`. Ngưỡng trùng: đặt sau khi có số đo với queue đúng.
- [~] CI fork: PR #23 (ĐÃ merge 12-09, 4d41c8165) `.github/workflows/chaos.yml` trên runner GitHub-hosted (không
      self-hosted: repo public) — hằng đêm 01:00 +07, workflow_dispatch, PR đụng tests/chaos; bản cũ =
      biến repo `CHAOS_OLD_REF` (mặc định d3ec6e4, đổi sau mỗi lần deploy prod). Lần chạy đầu PASS ~35 phút.
      Gate trước tag: `gh run list --workflow chaos.yml --commit <sha>`.
- [~] MQTT persistent session khi chuyển node (12-08, PR #19, ĐÃ merge 12-09): takeover trả
      `session_present=0` và inflight QoS1/2 chưa ack **kẹt mãi** (main: không gửi lại sau 150 s; sửa: DUP
      sau 0,01 s). Gốc: handler dùng `!isNew` thay `claim.continuesSession`; inflight khôi phục có
      SentAt=0 nên retry không chọn. Offline queue đi theo khi takeover: ĐẠT (12-09, 5/500/2000 tin, mất 0
      trùng 0, cả main lẫn bản sửa).
- [~] Tin QoS1/2 vượt hàng chờ pending → giao sai thứ tự (chế độ inflight_overflow=1, prod đang dùng):
      PR #20 (ĐÃ merge 12-09). e2e 2000 tin: main đảo 1/6 lượt, bản sửa 0.
- [x] Test chập chờn `TestMaxExpiryIntervalLeavesSmallerValues` (callback DISCONNECT chạy goroutine) — sửa
      trong PR #19 (7b8d2f95c), 60/60 PASS.

**Xong khi.** t13 trùng ≤ 50/batch, mất 0 ở 3 lần chạy liên tiếp; chaos tests chạy được bằng 1 lệnh
`make chaos` trên testvm.

---

## P2-5. Nâng cấp an toàn: version dữ liệu + rolling lẫn bản

**Bối cảnh.** d3ec6e4 đổi layout đĩa một chiều → rollback cần backup ~1,2 GB/node + initContainer
restore; bản cũ chạy trên data mới thì kẹt consumer, mất message im lặng (tur.sh).

**Việc.**
- [x] File `data/FORMAT` ghi version layout (12-08, PR #14 `feat/p2-5-data-format`): `storage.badger_dir/FORMAT` = "fluxmq-data-format 2"; mới hơn/hỏng → thoát trước khi mở
      dữ liệu; chưa có → mở, migrate, rồi ghi. testvm: 6 tình huống chạy binary thật đúng. Không backport:
      prod chỉ từng có layout 2, bản cũ không đọc FORMAT nên chỉ bảo vệ rollback từ sau bản này.
- [~] Quy tắc (đã ghi ở docs `deployment/upgrades`, chưa có `migrate --down`): mỗi đổi layout có migration + (nếu được) lệnh hạ cấp `fluxmq migrate --down`; không được
      thì CHANGELOG ghi "một chiều" + checklist backup.
- [x] Proto cluster (gRPC giữa node): có `buf breaking` (đang có `proto-breaking`) — test cluster lẫn bản
      N-1/N: `rolling-upgrade.sh` chạy cụm lẫn bản suốt quá trình nâng, nằm trong chaos hằng đêm (PR #23,
      bản cũ = `CHAOS_OLD_REF`). 12-09 d3ec6e4 → 4d41c8165 PASS.
- [x] (PR #29 merged 12-10: cờ `-data-format-status` + mẫu trong docs upgrades, dùng chung mọi release) Mẫu manifest k8s trong `deployments/` có sẵn initContainer backup theo version (tổng quát hoá cái
      đang dùng ở deploy_aiot), bật bằng 1 biến.

**Xong khi.** Thử chạy image cũ trên data mới → thoát với lỗi FORMAT; test cluster lẫn bản pass.

---

## P2-6. Cluster: dừng node êm + giảm phụ thuộc etcd

**Bối cảnh.** Mỗi lần restart 1 node: etcd timeout ~5 s → device-control "internal server error" vài
giây (09-27). Đợt d3ec6e4 (12-06) đo được: publisher AMQP của service mất ~5 s (13:20:13→13:20:18Z),
`clients` UpdateState chờ publisher 3 s rồi lỗi → device-control 53 lần 500 trong 1 phút. Node vừa restart
không nhận lại client nào cho tới khi node khác restart (client không tự cân bằng lại). Pod bị SIGTERM là cắt ngang consumer và kết nối loa.

**Đo 12-07 (testvm, `~/work/drain/drain.sh`, 3 node + nginx như prod, 3000 thiết bị + AMQP pub/sub):**
- Broker dừng đã nhanh: SIGTERM → thoát ~3,3 s. etcd nhúng tự chuyển leader. Nếu nginx chọn trúng node
  sống thì reconnect mất 7–9 ms, dù node bị dừng là leader etcd hay leader raft.
- **Gốc sự cố ~5 s là nginx.** `random two least_conn` ưu tiên đúng pod vừa restart (0 conn), DNS headless
  vẫn trả IP chết, nên nginx phải chờ hết `proxy_connect_timeout` (MQTT 10s, AMQP không đặt = 60s).
  Với timeout cũ: 4/6 lần ~450 thiết bị reconnect p50 3,4 s, publisher AMQP lỗi 601 tin. Với timeout 1s:
  4/4 lần p50 9 ms, 0 lỗi. Đã sửa ở deploy_aiot `fix/nginx-fluxmq-connect-timeout` d3914c7, CHƯA apply.
- Vì vậy drain trong broker giá trị thấp hơn dự kiến. Hoãn tới khi số kết nối lớn (bão reconnect).

**Việc.**
- [x] Health `/livez` + `/readyz` (PR #10). Prod đang dùng `/ready` cho cả liveness → đổi khi deploy.
- [x] Cân bằng lại kết nối: `cluster.rebalance` (PR #11, mặc định tắt). testvm: node restart từ 0 lên
      819/1091/1090 sau 2 vòng, 0 lỗi thiết bị.
- [~] Drain khi SIGTERM (trong `terminationGracePeriodSeconds 30`) — PR #34 (12-10): bước 3 giãn nhịp ngắt trong drain_timeout/2, ≥1000/s (≤1000 kết nối như cũ); bước 1/2/4 chưa làm (12-10: hoãn — listener đã đóng ngay khi SIGTERM, nginx gọi thẳng DNS pod nên readiness vô tác dụng; làm bước 1 khi chuyển HAProxy có health check, bước 2 khi ≥10K loa):
  1. ngừng nhận kết nối mới, báo readiness = false;
  2. chuyển quyền sở hữu consumer group/raft leader sang node khác (leadership transfer);
  3. MQTT 5: gửi DISCONNECT reason 0x9C (use another server) / 0x8B (server shutting down);
     MQTT 3: đóng dần theo lô (vd 1000 conn/giây) để tránh bão reconnect;
  4. flush cursor/commit rồi mới thoát.
- [x] etcd trên đường nóng (**PR #24 ĐÃ merge cda49fefc 12-09, chưa deploy**; clean 7→4 lượt/reconnect): rà các lời gọi etcd đồng bộ khi publish/subscribe/connect; chuyển sang cache
      cục bộ + watch, chỉ ghi bất đồng bộ; timeout ngắn + retry có jitter. Đo `fluxmq_etcd_request_*`
      (P0-1) trước.
      **Rà 12-08 (đọc code, chưa đo):** hướng 1 (bỏ ghi khi SUBSCRIBE lại không đổi) = PR #15. mỗi lần loa MQTT kết nối lại (cluster bật) đi qua etcd
      ~5–8 lượt, trong đó 2–4 lượt GHI:
      | Bước | Hàm | etcd |
      |---|---|---|
      | CONNECT: kiểm chủ phiên | `GetSessionOwner` (session.go ~114) | Get linearizable — dù đã có `ownerCache` được watch |
      | CONNECT: phiên cũ có gì | `sessionSubscriptions` → `GetSubscriptionsForClient` | Get |
      | CONNECT: nhận quyền | `AcquireSession` | Txn (+Txn renew nếu claim cũ của chính node) |
      | Phiên mới: dọn sub mồ côi | `removeOrphanedClusterSubscriptions` | Get (+Delete nếu có) |
      | Khôi phục sub (session.go ~1281) / mỗi SUBSCRIBE (subscribe.go ~107) | `AddSubscription` | Get + Txn **mỗi filter, kể cả khi y hệt bản đã lưu** |
      | DISCONNECT | `ReleaseSession` (+`RemoveAllSubscriptions` nếu clean) | Txn (+Delete) |
      AMQP: `AcquireSession` mỗi connection (connection.go ~316), `AddSubscription` mỗi consume
      (channel.go ~1698). Hướng sửa (giữ đúng ngữ nghĩa, Txn `AcquireSession` vẫn là nguồn quyết định):
      1. `AddSubscription`: đọc từ cache watch (`subTrie`/cache theo client, có ModRevision) thay Get;
         **bỏ Txn khi sub không đổi** → loa đăng ký lại cùng topic không còn ghi etcd.
      2. `GetSessionOwner` trên CONNECT: dùng `ownerCache` làm gợi ý; cache cũ → `AcquireSession` trả
         `SessionOwnedError` → lúc đó mới takeover (đường hiếm).
      3. Gộp đọc sub phiên cũ vào cùng Txn với claim (Then: OpGet sub) → bớt 1 round trip.
      Ước: ghi etcd mỗi lần kết nối lại 2–4 → 1 (claim), đọc ~4 → 0–1. Cần cho cả P4 (reconnect hàng
      loạt). Đo trước/sau bằng bench etcd 100K reconnect (P4).
      **12-09 PR #24 (chưa merge):** metric `fluxmq_etcd_request_*` + gộp lượt gọi. Đo 5000 thiết bị:
      clean 7 → 4 lượt/thiết bị (Range 3 → 1), persistent 6,33 → 5,70; chờ slot 905 → 440 s. Hướng 2
      (ownerCache cho GetSessionOwner) BỎ: watch trễ → takeover nhầm owner cũ (comment trong code).
      Còn lại mỗi lần kết nối lại (clean): Range owner + Txn claim + Txn sub + Txn release khi ngắt.

**Xong khi.** Rolling 3 node trên testvm với 21 client service giả lập: 0 lỗi phía client ngoài retry;
t13 không tăng trùng.

**Ngoài repo (hạ tầng aiot_cloud).** Chia 3 pod sang 3 máy (podAntiAffinity + PV local-path theo node);
hiện cả 3 trên prod-radio là điểm chết chung lớn nhất, broker nào cũng vậy.

---

## P4. Quy mô 500K–1M thiết bị (phân tích lý thuyết 12-08; đo reconnect 10K 12-08)

**Bối cảnh.** Ngoại suy từ bench 10K/50K testvm + đọc `cluster/etcd.go`. Kết luận: RAM broker KHÔNG nghẽn
đầu tiên; nghẽn trước là etcd, nginx, kernel. Kiến trúc hiện tại trần ước ~100–200K thiết bị kể cả khi
làm hết việc nhỏ/vừa; ≥500K bắt buộc đổi kiến trúc trạng thái client + tầng LB.

**Đo thật 12-08 — kết nối lại hàng loạt 10K** (testvm, `~/work/sstorm.sh IMAGE CLEAN N`: 10K loa qua
nginx TLS, `docker restart nginx` → rớt cùng lúc; đếm thời gian tới đủ 10K + revision etcd):

| Bản | clean session | Đủ 10K sau | Ghi etcd/loa | ERROR broker |
|---|---|---|---|---|
| main 0351baf | true | 13,9 s | 4,0 | 0 |
| main 0351baf | false | 160 s | 11,2 | ~63K |
| #15 etcdnoop | false | 153 s | 10,9 (−3%) | ~64K |

- Phiên bền (clean=false) chậm ~11× do **takeover**: loa vào node khác node cũ đang giữ phiên offline →
  RPC `SendTakeover` sang node cũ. Dồn vài nghìn RPC cùng lúc → `context deadline exceeded` → circuit
  breaker theo peer mở sau 5 lỗi, đóng 10 s (`cluster/circuit.go`) → MỌI takeover tới node đó fail ngay
  (`circuit open for peer`) → CONNECT bị từ chối, loa thử lại → vòng lặp. Breaker dùng chung với
  publish/route nên lúc đó định tuyến tin sang node đó cũng bị chặn.
  **ĐÃ SỬA PR #18** (12-08): gốc thật là khoá phiên Sharded 128 ngăn bị CONNECT giữ khi chờ RPC →
  node cũ chờ khoá p50 6 s/max 90 s. Sửa: keylock.Exact theo client + hãm 128 KV etcd/node (interceptor)
  + leaseRecoveryMu RWMutex + dọn khoá takeover kẹt (bug có sẵn: 524/10K loa kẹt vĩnh viễn) + breaker
  riêng + v5 Server Busy. 10K phiên bền 160 → 11,1 s, 0 ERROR; 30K: main không hồi phục, PR 38 s.
  Còn: takeover khác node trả session_present=false (có sẵn).
- #15 chỉ bớt ~3% ghi etcd vì phiên bền vẫn ghi lại session/ownership/takeover lock; khoản lớn nằm ở
  takeover (P2-6 ý 2/3).
- **Prod hiện không bị**: log 48h cả 3 pod chỉ 1 lần "session taken over" → loa đang dùng clean
  session. Giữ nguyên clean session cho firmware; nếu đổi sang phiên bền phải sửa takeover trước.

**Nút thắt (theo thứ tự sẽ gặp).**
1. **nginx — cổng nguồn tới broker, trần ~150–190K.** Mỗi conn loa = 1 conn nginx→broker; mỗi bộ
   (IP nginx, IP:port broker) chỉ ~28–64K cổng nguồn → 3 broker × 1 IP nginx ≈ 3 × 64K, thêm RAM không giúp.
   RAM nginx ~60 KB/conn kể cả TLS (bench 50K ≈ 3 GiB) → 1M ≈ 60 GB riêng tầng LB. `worker_connections`
   (prod 10000/worker, trần ~40K) chỉ là cấu hình.
2. **etcd — nặng nhất.** Mỗi lần loa kết nối ghi `/sessions/<client>` (có lease) + `/subscriptions/<client>`
   (1 key/client, mảng JSON, ghi lại mỗi SUBSCRIBE kể cả khi không đổi — xem P2-6); MỌI node watch cả hai
   prefix → mỗi node giữ bản sao trạng thái mọi client. 1M loa ≈ 2 triệu key, kết nối lại hàng loạt =
   2–4 triệu lượt ghi; etcd (raft + fsync) thực tế
   ~5–20K ghi/s → **sau mất điện/mất mạng diện rộng, chỉ riêng ghi etcd đã mất vài phút**, kéo chậm cả leader
   election + metadata queue (sự cố "etcd timeout 5s" phóng to). DB etcd mặc định 2–8 GB; event watch nhân
   theo số node. `pruneOrphanedSubscriptions` mỗi 5' (548b57e đã đổi sang 2 lần đọc range, có trên prod)
   vẫn quét toàn bộ /sessions + /subscriptions → ở 1M mỗi lượt kéo vài trăm MB từ etcd.
3. **Kernel/k3s.** `nf_conntrack_max` mặc định ~262K, mỗi loa chiếm 2 mục (loa→nginx, nginx→broker) →
   ~130K loa là đầy bảng, rớt gói im lặng. Thêm: fd, `tcp_mem`, socket buffer. Hiện cả cụm trên 1 máy
   prod-radio → quy mô này bắt buộc nhiều máy thật.
4. **CPU bắt tay TLS khi kết nối lại.** RSA-4096 ~490 sign/s/core (testvm CPU `host`) → 1M bắt tay ≈ 2000
   core-giây (16 core ~2 phút, chưa tính retry). ECDSA P-256 nhanh hơn ~20–50×.
5. **Lưu lượng message.** 10K loa ≈ 333 msg/s → 1M ≈ 33K msg/s vào stream `events` + ~17K PINGREQ/s.
   Queue raft, consumer AMQP (device-control, re, timescale-writer), Postgres/Timescale đều phải chịu ×100.
   `route_batch_max_delay` 50ms đang trần ~20 msg/s/conn chiều xuống loa.
6. **RAM broker (sau P1-3).** ~51 KB heap + 13 KB stack (2 goroutine) + bản sao session/subscription mọi
   client trong router mỗi node; tính dư GC ≈ 80–100 KB/conn → 1M ≈ 80–100 GB cả cụm (vd 8–10 node ×
   100–125K conn × 12–16 GB). Mỗi node +~250 MB cố định (badger + raft); bản sao trạng thái toàn cụm có
   thể +1–2 GB/node ở 1M. 2M goroutine → GC quét stack nặng (giống CPU node1 bench 50K).

**Việc.**
- [ ] ~~(nhỏ) Chứng chỉ ECDSA + TLS session resumption cho cổng thiết bị.~~ 12-10: resumption ĐÃ bật sẵn ở nginx (cache+ticket 4h); ECDSA không làm khi chưa rõ firmware có ghim cert RSA (deploy_aiot docs/SCALE-connection-limits.md).
- [x] (nhỏ) sysctl: `nf_conntrack_max`, fd, `tcp_mem`; ghi vào manifest/hướng dẫn node. — 12-10 đo prod, hướng dẫn theo ngưỡng ở deploy_aiot docs/SCALE-connection-limits.md (nhánh docs/scale-kernel-limits); sysctl net.* theo netns → đặt trong pod; trần đầu tiên là nginx worker_connections ~40K.
- [ ] (vừa, bắt buộc từ ~150K) Nhiều IP nguồn nginx (`proxy_bind`) hoặc nhiều LB, hoặc broker tự
      terminate TLS và LB chỉ chuyển L4.
- [x] (PR #28 merged 12-10, chưa deploy) Bỏ các vòng quét toàn bộ etcd theo chu kỳ (prune: 548b57e đã gom thành 2 range
      read, nhưng vẫn quét hết mọi client).
- [ ] (**lớn, đổi kiến trúc**) Không ghi session/subscription từng client lên etcd: giữ tại node, tìm chủ
      phiên bằng consistent hashing/gossip; etcd chỉ còn metadata cluster (cách EMQX/Mria tách).
- [ ] (firmware) Kết nối lại có backoff + jitter để 1M loa không dồn cùng một giây.
- [x] (vừa) Gộp goroutine/keepalive mỗi conn (PR #25). Còn: GOMEMLIMIT theo node.
- [ ] (lớn, ngoài fluxmq) Downstream (queue, consumer, DB) chịu ~33K msg/s.

**Đo trước khi làm.** ĐÃ ĐO 12-09 (testvm 8 CPU, 3 node 3,5 GiB, TCP thẳng không nginx,
`~/work/estorm100k/run.sh`; kill -9 100K client rồi kết nối lại ngay):

| | d06270680 | 4d41c81 |
|---|---|---|
| Kết nối dần 100K (đặt 2000/s) | 134–150 s (~700/s), 0 lỗi, etcd p99 ≤ 50 ms, 3 lượt/thiết bị (clean) / 4 (bền) | 142 s, 0 lỗi |
| Bão 100K clean=true | 246 s (~400/s) | 316 s |
| Bão 100K clean=false | 274 s | 212 s |

- Trần: etcd ~1.900 lượt KV/s ≈ 625 phiên/s; thực tế chỉ 250–470/s vì request chờ slot KV (128/node)
  tới hết hạn 5 s → 7 lượt/thiết bị thay vì 3, 90–170K ERROR `context deadline exceeded`/node.
  Không OOM/restart, client nào cũng vào lại được. Prod ~10K loa ≈ 30 s.
- Quét định kỳ ở 100K (mỗi node/5'): owner 3,3 MB, self-heal 2,8 MB, prune 5,5 MB, sub cache 28,4 MB
  (+ dựng lại trie) → cụm ~120 MB/5'. Đã sửa (dòng trên).
- [ ] ~~Từ chối sớm khi etcd quá tải~~ — ĐO 12-10, KÉM HƠN, bỏ (nhánh `perf/connect-admission` c48a00715 chỉ local, không PR).
      Ý tưởng: giới hạn 64 CONNECT đang chờ etcd mỗi node, chờ quá 1 s thì CONNACK 0x03/0x88 ngay.
      Bão 100K `clean=true` (`~/work/estorm100k/admit.sh`): d06270680 246 s → admission HẾT 900 s mới 69,2K/100K;
      etcd 7 → 8,6 lượt/thiết bị, chờ slot KV cộng dồn 390.815 s, client fail ~1 triệu lượt.
      Lý do: device-bench (như firmware hiện tại) thử lại ngay khi bị từ chối → mỗi lần thử lại tốn thêm
      accept + lượt etcd, tải không giảm mà kết nối thành công còn ít hơn. Chỉ làm lại khi firmware có backoff + jitter (mục dưới).

**Xong khi.** Có số đo trần etcd (100K reconnect) + kế hoạch kiến trúc trạng thái client được duyệt.

---

## P3. Có thì tốt (làm khi có nhu cầu)

- [ ] **Xác thực/ACL cho thiết bị mới** (ESP32, MQTT 1883, payload 0xAF v3): ACL theo topic theo
      clientid/username (mẫu `devices/{clientid}/#`), xác thực JWT/HTTP callout có cache. Liên quan
      `fluxmq-auth-config`.
- [ ] **Admin UI**: trang lag group/unacked/consumer theo queue (dùng API P0-1), nút ngắt client, bật trace.
- [ ] **Bridge/rule engine**: KHÔNG làm — aiot_cloud đã có timescale-writer + re.
- [ ] **MQTT over QUIC**: chỉ xem xét nếu loa 4G rớt phiên nhiều (hiện rớt do nhà mạng cắt phiên 24h,
      không phải do giao thức).

---

## Theo dõi upstream

Mỗi lần merge upstream absmach/fluxmq: ghi lại mục nào ở đây upstream đã làm (tránh làm trùng), và
mục nào fork làm nên gửi PR ngược (metrics Prometheus, trần unacked là ứng viên tốt).

- 12-09: main d06270680 soak testvm ĐẠT (`~/work/s1209.sh` + rerun `s1209b.sh`: bench 50K, t13, t30×3, repro 20', soak 180', t2).
- 12-10 00:47–00:58 +07: d06270680 ĐÃ deploy prod (3 node, nâng 2→1→0, 0 ERROR, RAM 191–319Mi so với 417–512Mi bản cũ). CHAOS_OLD_REF=d06270680. Main 462051026 (#28–#31) chưa deploy.
- 12-09: PR #27 merge upstream đến b4f348c7a (#712–#722; auth callout thêm connection/protocol, topic giữ nguyên). 71 gói PASS.

## Test chập chờn đã biết

- [x] (PR #26, 40/40 PASS) `tests/faults TestCrossNodeExchangeNeverStalls`: fail ~10% dưới `-race` (gốc 4d41c8165 5/40, sau
      #25 4/~38), luôn mất các tin ĐẦU → route đăng ký lan sang node khác qua etcd watch (bất đồng bộ),
      test gửi ngay sau SUBACK. Sửa test: chờ route có ở node kia (vd publish thử tới khi nhận) rồi mới đo.
      Hành vi cụm (SUBACK trước khi node khác biết route) giống EMQX, không coi là bug.
