*Ý đồ thiết kế quy trình 3 bước
-Mục tiêu của quy trình này là:
+Bước 1 (Options & Trade-offs): Không vội viết code mà đánh giá nhiều lựa chọn kiến trúc (Kafka vs RabbitMQ).
+Bước 2 (What-if Scenario): Kiểm tra khả năng chịu lỗi trong môi trường thực tế khi dịch vụ Email bị sập trong thời gian dài và tránh gửi email trùng lặp.
+Bước 3 (Code Generation with CoT): Sau khi đã thống nhất kiến trúc, yêu cầu AI sinh mã nguồn Java Spring Boot chuẩn production-ready với Kafka, Redis, Retry, DLQ và 
Logging.
*Nội dung của Prompt tương ứng với bước 1
"Role:Bạn là System Architect có kinh nghiệm thiết kế hệ thống Event-Driven Architecture quy mô lớn.
Goal:Tư vấn lựa chọn Message Broker phù hợp cho hệ thống thương mại điện tử phát sinh sự kiện OrderCompletedEvent sau khi khách hàng thanh toán thành công.

Context:
Các dịch vụ cần nhận sự kiện gồm:
- Email Service
- Notification Service
- Analytics Service
- Loyalty Point Service

Mỗi ngày có hàng triệu đơn hàng.

Task:
Hãy đề xuất và so sánh 2 giải pháp:

1. Apache Kafka
2. RabbitMQ

Lập bảng so sánh theo các tiêu chí:
- Throughput
- Latency
- Scalability
- Message Retention
- Reliability
- Consumer Groups
- Replay Message
- Độ phức tạp vận hành

Cuối cùng đưa ra khuyến nghị nên sử dụng giải pháp nào cho hệ thống lớn.

Format:
Trình bày dưới dạng bảng và kết luận cuối cùng."
*Nội dung của Prompt tương ứng với bước 2
"Role:Bạn là Distributed System Architect.
Goal:Đánh giá khả năng chịu lỗi của kiến trúc Kafka khi Email Service bị gián đoạn.

Context:
Hệ thống sử dụng Kafka để phát sự kiện OrderCompletedEvent.

Giả định:
Email Service bị sập hoàn toàn trong 3 giờ.

Task:
1. Phân tích xem message trên Kafka có bị mất hay không.
2. Giải thích cơ chế Kafka Offset giúp Email Service tiếp tục xử lý khi hoạt động trở lại.
3. Thiết kế giải pháp chống gửi email trùng lặp.
4. Đề xuất sử dụng Redis làm Idempotency Key Store.
5. Mô tả luồng xử lý:
   - Nhận event
   - Kiểm tra Redis
   - Gửi email
   - Đánh dấu đã xử lý
6. Nêu các rủi ro còn tồn tại và cách giảm thiểu.

Format:
- Phân tích kiến trúc
- Sơ đồ xử lý ASCII
- Khuyến nghị triển khai thực tế"
*Nội dung của Prompt tương ứng với bước 3
"Role:Bạn là Senior Java Developer chuyên về Event-Driven Architecture.
Goal:Viết Kafka Consumer xử lý OrderCompletedEvent.

Context:
Hệ thống sử dụng:
- Spring Boot 3.x
- Kafka
- Redis
- Lombok
- Spring Retry

Ràng buộc nghiệp vụ:
- Mỗi event chỉ gửi đúng 1 email.
- Dùng Redis làm Idempotency Key Store.
- Kiểm tra event đã xử lý chưa trước khi gửi email.
- Nếu Mail Server lỗi:
  + Retry tối đa 3 lần.
  + Sau 3 lần thất bại chuyển sang Dead Letter Queue (DLQ).

Yêu cầu CoT:
Trước khi viết code:
1. Phân tích luồng xử lý.
2. Giải thích cơ chế chống gửi trùng.
3. Giải thích Retry và DLQ.

Sau đó sinh:
- OrderEventListener
- Redis xử lý Idempotency
- KafkaListener
- Logging bằng @Slf4j
- Retry
- DLQ handler

Format:
Java code hoàn chỉnh có chú thích tiếng Việt."
*Minh chứng thực tế
-Phần so sánh các Broker ở Bước 1
| Tiêu chí          | Kafka                      | RabbitMQ        |
|-------------------|----------------------------|-----------------|
| Throughput        | Rất cao (hàng triệu msg/s) | Trung bình      |
| Latency           | Thấp                       | Rất thấp        |
| Scalability       | Rất tốt                    | Tốt             |
| Message Retention | Lưu dài hạn                | Chủ yếu queue   |
| Replay Message    | Hỗ trợ mạnh                | Hạn chế         |
| Consumer Groups   | Có                         | Không mạnh bằng |
| Reliability       | Cao                        | Cao             |
| Vận hành          | Phức tạp hơn               | Dễ hơn          |

-Giải pháp thiết kế chống trùng lặp với Redis ở Bước 2
+Redis Idempotency Key Store
+Key:email:event:{eventId}
+Value:PROCESSED
+Luồng:

OrderCompletedEvent
        |
        v
Kafka Consumer
        |
        v
Check Redis
        |
    +---+---+
    |       |
 Exists?  Not Exists
    |         |
 Skip      Send Email
              |
              v
         Save Redis
              |
              v
         Commit Offset

ASCII Flow

Kafka
  |
  v
Consumer
  |
  v
Redis Check
  |
  +--> Exists --> Ignore
  |
  +--> Not Exists
             |
             v
       Email Service
             |
             v
        Redis Save
             |
             v
      Commit Offset

-Mã nguồn Java Kafka Consumer tối ưu tích hợp Redis và logic xử lý ngoại lệ hoàn chỉnh ở Bước 3
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;
    private final KafkaTemplate<String, OrderCompletedEvent> kafkaTemplate;

    private static final String DLQ_TOPIC =
            "order-completed-dlq";

    @KafkaListener(
            topics = "order-completed",
            groupId = "email-service")
    public void consume(OrderCompletedEvent event) {

        String key =
                "email:event:" + event.getEventId();

        // Kiểm tra idempotency
        if (Boolean.TRUE.equals(redisTemplate.hasKey(key))) {

            log.info(
                    "Event {} đã được xử lý trước đó",
                    event.getEventId());

            return;
        }

        try {

            sendEmailWithRetry(event);

            redisTemplate.opsForValue()
                    .set(key, "PROCESSED");

            log.info(
                    "Đã xử lý event {}",
                    event.getEventId());

        } catch (Exception ex) {

            log.error(
                    "Gửi email thất bại cho event {}",
                    event.getEventId(),
                    ex);

            kafkaTemplate.send(
                    DLQ_TOPIC,
                    event);

            log.error(
                    "Đã chuyển event {} sang DLQ",
                    event.getEventId());
        }
    }

    @Retryable(
            retryFor = Exception.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 3000))
    public void sendEmailWithRetry(
            OrderCompletedEvent event) {

        emailService.sendOrderCompletedEmail(event);
    }

    @Recover
    public void recover(
            Exception ex,
            OrderCompletedEvent event) {

        throw new RuntimeException(
                "Retry thất bại sau 3 lần",
                ex);
    }
}
