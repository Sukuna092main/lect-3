# Lecture 03 – Logical Clock Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 3 (Lecture 03 – Time and Synchronization)
- **Nhóm bài tập:** Group 1 – Attendance Labs
- **Tên bài tập:** Logical Clock Simulator
- **Ngôn ngữ / Stack:** Python 3 (Threads + `queue.Queue`, thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** 3 concurrent thread processes (`P0`, `P1`, `P2`) communicating via thread-safe queues with Lamport & Vector clocks.
- **Sản phẩm bàn giao (Deliverables):** Executable source code, event execution log showing Lamport/Vector updates & conflicts.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **Lamport Clock Update Mechanics (25%):** Correct `max()` and increment handling on local, send, and receive events.
  - **Vector Clock Merge Logic (35%):** Correct component-wise max merge across size-3 integer arrays.
  - **Concurrency Conflict Detection (20%):** Accurate evaluation of vector concurrency operator (`||`) and conflict logging.
  - **Code Quality & Logging Transparency (20%):** Clean multi-threaded synchronization and detailed output traces.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Chạy mô phỏng 3 tiến trình `P0`, `P1`, `P2`:**
   ```bash
   python lect3/simulator.py
   ```

---

## Ảnh chụp màn hình kết quả chạy chương trình

![Kết quả chạy chương trình Lecture 03](screenshots/demo.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Môn học:** Các Hệ Thống Phân Tán (Distributed Systems)  
**Bài giảng:** Lecture 03 - Time, Physical Clocks, and Clock Synchronization  
**Tài liệu:** [Lect03_time_and_synchronization.pdf](Lect03_time_and_synchronization.pdf), slide 52-54 (trang PDF 51-53)  
**Mã nguồn:** [simulator.py](simulator.py)  
**Ngôn ngữ:** Python 3, sử dụng thư viện chuẩn.

## 1. Mục tiêu và yêu cầu

Xây dựng chương trình mô phỏng ba tiến trình `P0`, `P1`, `P2` bằng ba luồng chạy đồng thời. Mỗi tiến trình giữ đồng hồ Lamport và vector clock riêng, chỉ trao đổi thông tin qua message-passing queues.

Chương trình đáp ứng các yêu cầu của đề:

- Sinh ngẫu nhiên ba loại sự kiện: tính toán cục bộ (`LOCAL`), gửi tin (`SEND`) và nhận tin (`RECV`).
- Đính kèm timestamp Lamport và vector vào message khi gửi.
- Cập nhật đồng hồ đúng quy tắc khi nhận message.
- Tự động phát hiện và ghi log khi vector trong message đồng thời với vector cục bộ trước lúc nhận.
- Thể hiện rõ trạng thái đồng hồ sau mỗi sự kiện được thực hiện.

Lab tập trung vào thời gian logic và quan hệ nhân quả; không yêu cầu cài đặt các thuật toán đồng bộ đồng hồ vật lý như Cristian, Berkeley hoặc NTP.

## 2. Kiến trúc chương trình

### 2.1. Luồng, queue và trạng thái riêng

```text
                       MAIN
                         |
                Khoi tao 3 worker
                         |
       +-----------------+-----------------+
       |                 |                 |
       v                 v                 v
   +-------+         +-------+         +-------+
   |  Q0   |         |  Q1   |         |  Q2   |
   +---+---+         +---+---+         +---+---+
       | get()           | get()           | get()
       v                 v                 v
   +-----------+     +-----------+     +-----------+
   | Worker P0 |     | Worker P1 |     | Worker P2 |
   | L0, V0    |     | L1, V1    |     | L2, V2    |
   +-----+-----+     +-----+-----+     +-----+-----+
         |                 |                 |
         +-----------------+-----------------+
                           | log
                           v
                    +--------------+
                    | Output queue |
                    +------+-------+
                           |
                           v
                    MAIN: print log

Kenh gui message giua cac worker:
P0 --put()--> Q1 hoac Q2
P1 --put()--> Q0 hoac Q2
P2 --put()--> Q0 hoac Q1
```

Mỗi inbox có thể nhận message từ hai worker còn lại, nhưng chỉ worker sở hữu inbox lấy message ra để xử lý.

| Thành phần | Vai trò |
| --- | --- |
| `Clock` | Lưu `pid`, số nguyên `lamport` và mảng `vector` gồm ba phần tử. |
| `concurrent(a, b)` | Kiểm tra hai vector có quan hệ đồng thời hay không. |
| `worker(pid, inboxes, output)` | Tạo đồng hồ riêng, sinh sự kiện và xử lý message. |
| `inboxes[0..2]` | Ba `queue.Queue` an toàn luồng, làm kênh nhận message. |
| `output` | Queue tập hợp log từ các worker để luồng chính in ra. |
| `run()` | Khởi tạo queue, chạy ba worker và chờ kết thúc. |
| `self_check()` | Kiểm tra các quy tắc đồng hồ bằng `assert`. |

Đối tượng `Clock` được tạo bên trong từng worker. Các worker không truy cập đồng hồ của nhau, không dùng mảng clock toàn cục hay biến cờ dừng dùng chung. `N = 3` chỉ là hằng số cấu hình số tiến trình.

### 2.2. Định dạng message

Message dữ liệu là một tuple:

```python
(sender_pid, lamport_timestamp, vector_timestamp)
```

Ví dụ:

```python
(0, 2, (2, 0, 0))
```

Message này được gửi bởi `P0`, có Lamport timestamp bằng `2` và vector timestamp bằng `[2, 0, 0]`.

Phương thức `snapshot()` chuyển vector từ list sang tuple để lưu một bản chụp độc lập. Khi sender tiếp tục cập nhật đồng hồ, timestamp của message đã gửi vẫn giữ nguyên.

## 3. Cơ sở lý thuyết và thuật toán

### 3.1. Quan hệ happened-before

Ký hiệu `a -> b` thể hiện sự kiện `a` xảy ra trước `b` theo quan hệ nhân quả:

1. Hai sự kiện trên cùng một tiến trình tuân theo thứ tự thực hiện của tiến trình đó.
2. Sự kiện gửi một message xảy ra trước sự kiện nhận chính message đó.
3. Quan hệ có tính bắc cầu: nếu `a -> b` và `b -> c` thì `a -> c`.

Hai sự kiện đồng thời, ký hiệu `a || b`, khi không có quan hệ happened-before theo cả hai chiều. Đồng thời ở đây không có nghĩa là bắt buộc xảy ra cùng một thời điểm vật lý.

### 3.2. Đồng hồ Lamport

Mỗi tiến trình khởi tạo `L = 0`.

- Sự kiện local hoặc send: `L = L + 1`.
- Sự kiện send: đính kèm giá trị `L` sau khi tăng.
- Sự kiện receive với timestamp `T`: `L = max(L, T) + 1`.

Quy tắc receive bảo đảm timestamp lúc nhận lớn hơn cả timestamp cục bộ trước đó và timestamp của message gửi tới.

Lamport bảo đảm:

```text
a -> b  =>  L(a) < L(b)
```

Chiều ngược lại không đúng: chỉ có `L(a) < L(b)` chưa đủ để kết luận `a -> b`. Hai sự kiện độc lập vẫn có thể có timestamp Lamport khác nhau.

### 3.3. Vector clock

Mỗi tiến trình `Pi` khởi tạo `Vi = [0, 0, 0]`.

- `Vi[i]` là số sự kiện của chính tiến trình `Pi` đã được ghi nhận.
- `Vi[j]` là số sự kiện của tiến trình `Pj` mà `Pi` đã biết thông qua lịch sử message.

Với sự kiện local hoặc send, chỉ tăng thành phần của chính tiến trình:

```python
self.vector[self.pid] += 1
```

Khi nhận vector `T`, tiến trình thực hiện hai bước:

```text
V[k] = max(V[k], T[k]) với mọi k
V[i] = V[i] + 1
```

Ví dụ `P1` nhận message có vector `[2, 0, 0]` khi vector cục bộ là `[0, 0, 0]`:

```text
Merge:       max([0,0,0], [2,0,0]) = [2,0,0]
Tăng tại P1: [2,0,0] -> [2,1,0]
```

Sau sự kiện nhận, `P1` biết hai sự kiện của `P0` và đã thực hiện một sự kiện của chính mình.

### 3.4. Phát hiện concurrency

Phép so sánh vector phải thực hiện theo từng thành phần:

```text
A <= B khi A[k] <= B[k] với mọi k
A < B  khi A <= B và có ít nhất một thành phần nhỏ hơn
A || B khi không A <= B và cũng không B <= A
```

Trong chương trình:

```python
def concurrent(a, b):
    a_le_b = all(x <= y for x, y in zip(a, b))
    b_le_a = all(y <= x for x, y in zip(a, b))
    return not a_le_b and not b_le_a
```

Không dùng trực tiếp toán tử `<` hoặc `<=` giữa hai list Python vì đó là so sánh theo thứ tự từ trái sang phải, không phải so sánh vector clock theo từng thành phần.

Việc kiểm tra concurrency diễn ra **trước khi merge**. Sau khi merge, vector mới đã bao gồm lịch sử của message, nên không còn đồng thời với vector trong message đó.

Ví dụ:

```text
Vector cục bộ trước khi nhận: [2,0,0]
Vector trong message:         [0,0,2]
```

Ở thành phần `P0`, vector cục bộ lớn hơn; ở thành phần `P2`, vector message lớn hơn. Hai vector không so sánh được theo quan hệ `<=`, nên chương trình ghi `CONFLICT DETECTED`.

Dòng log này so sánh lịch sử cục bộ trước lúc nhận với lịch sử trong message. Sự kiện gửi và sự kiện nhận của cùng message vẫn luôn có quan hệ nhân quả.

`CONFLICT DETECTED` là tên log theo đề lab. Trong hệ thống lưu trữ thực tế, hai vector đồng thời chưa đủ để khẳng định xung đột dữ liệu; còn phải xét hai thao tác có cập nhật dữ liệu xung đột hay không.

## 4. Cách tổ chức thực thi

### 4.1. Sinh sự kiện ngẫu nhiên

Mỗi worker thực hiện 15 lượt chọn ngẫu nhiên giữa `LOCAL`, `SEND` và `RECV`.

- `LOCAL`: tăng Lamport và thành phần vector của chính worker, sau đó ghi log.
- `SEND`: tăng đồng hồ, chọn một worker khác làm đích, rồi gửi snapshot qua inbox của đích.
- `RECV`: thử lấy message bằng `get_nowait()`. Nếu có message dữ liệu thì kiểm tra concurrency và cập nhật đồng hồ; nếu queue rỗng thì không có sự kiện receive và không tăng clock.

Vì có thể chọn receive lúc queue rỗng, 15 lượt chọn không đồng nghĩa với đúng 15 sự kiện. Ngoài ra, worker có thể nhận thêm dữ liệu trong giai đoạn kết thúc.

Mỗi worker có bộ sinh ngẫu nhiên riêng với seed `100 + pid`. Khoảng nghỉ 10-30 ms giúp các luồng có cơ hội chạy xen kẽ; thời gian nghỉ không được dùng để tính logical clock.

Seed cố định không bảo đảm log giống hệt giữa các lần chạy vì lịch thực thi luồng có thể thay đổi.

### 4.2. Kết thúc qua message

Sau giai đoạn sinh sự kiện, mỗi worker gửi `None` vào inbox của hai worker còn lại để thông báo không gửi thêm message dữ liệu nữa. Worker tiếp tục nhận cho đến khi đã nhận đủ hai thông báo kết thúc.

Mỗi sender đưa toàn bộ message dữ liệu vào queue trước thông báo `None` của mình. Với tính FIFO của queue, khi receiver đã lấy đủ thông báo từ cả hai sender thì mọi dữ liệu gửi trước các thông báo đó cũng đã được lấy ra và xử lý.

Worker sau đó gửi `None` vào output queue. Luồng chính nhận đủ ba thông báo thì gọi `join()` để chờ các worker kết thúc.

Các thông báo `None` là message điều khiển của vòng đời mô phỏng, không được tính là sự kiện ứng dụng cập nhật logical clock.

## 5. Chạy chương trình và kiểm thử

### 5.1. Lệnh chạy

Từ thư mục gốc `labs_distributed_system`:

```powershell
python .\lect3\simulator.py --test
python .\lect3\simulator.py
```

Lệnh kiểm tra trả về:

```text
ALL CHECKS PASSED
```

### 5.2. Các trường hợp kiểm tra trong mã nguồn

| Trường hợp | Kết quả mong đợi và đã kiểm tra |
| --- | --- |
| `[1,0,0]` so với `[0,1,0]` | Đồng thời. |
| `[1,0,0]` so với `[2,1,0]`, xét cả hai chiều gọi hàm | Không đồng thời. |
| Hai vector bằng `[1,0,0]` | Không đồng thời. |
| `P0` tăng clock sau khi tạo snapshot | Message vẫn giữ `(0, 2, (2,0,0))`. |
| `P1` nhận timestamp `L=2`, `V=[2,0,0]` từ trạng thái ban đầu | `L=3`, `V=[2,1,0]`. |
| `P2` có `L=1`, `V=[0,0,1]`, nhận `L=4`, `V=[2,2,0]` | Phát hiện concurrency, rồi cập nhật thành `L=5`, `V=[2,2,2]`. |
| So sánh vector của `P2` sau merge với vector vừa nhận | Không còn đồng thời. |
| `P0` có `L=3`, `V=[3,0,0]`, nhận `L=1`, `V=[0,1,0]` | `L=4`, `V=[4,1,0]`; đồng hồ không giảm. |

### 5.3. Log thực nghiệm

Trích từ một lần chạy trực tiếp mã nguồn trong thư mục `lect3`:

```text
[P0] LOCAL EVENT | Lamport: 1 | Vector: [1, 0, 0]
[P2] LOCAL EVENT | Lamport: 1 | Vector: [0, 0, 1]
[P0] LOCAL EVENT | Lamport: 2 | Vector: [2, 0, 0]
[P2] SEND MSG to P0 | Lamport: 2 | Vector: [0, 0, 2]
[P0] CONFLICT DETECTED with P2! Vector [2, 0, 0] || [0, 0, 2]
[P0] RECV MSG from P2 | Lamport: 3 | Vector: [3, 0, 2]
[P1] SEND MSG to P0 | Lamport: 1 | Vector: [0, 1, 0]
[P0] CONFLICT DETECTED with P1! Vector [3, 0, 2] || [0, 1, 0]
[P0] RECV MSG from P1 | Lamport: 4 | Vector: [4, 1, 2]
```

Phân tích lần `P0` nhận message từ `P2`:

1. Trước khi nhận, `P0` có `L=2`, `V=[2,0,0]`.
2. Message của `P2` mang `L=2`, `V=[0,0,2]`.
3. Hai vector đồng thời, nên xuất hiện log `CONFLICT DETECTED`.
4. Lamport sau khi nhận: `max(2,2)+1 = 3`.
5. Merge vector: `max([2,0,0], [0,0,2]) = [2,0,2]`.
6. Tăng thành phần của receiver `P0`: `[2,0,2] -> [3,0,2]`.

Ở lần nhận tiếp theo, timestamp message của `P1` chỉ bằng `1`, nhưng Lamport của `P0` vẫn tăng từ `3` lên `max(3,1)+1 = 4`.

### 5.4. Tổng hợp lần chạy được đối chiếu

| Chỉ tiêu | Kết quả |
| --- | --- |
| Số worker | 3 |
| Số message dữ liệu gửi | 13 |
| Số message dữ liệu nhận | 13 |
| Số log phát hiện concurrency | 13 |
| Lamport trên từng worker | Tăng sau mỗi sự kiện ứng dụng. |
| Thành phần vector của chính worker | Tăng đúng 1 sau mỗi sự kiện ứng dụng. |
| Các thành phần vector còn lại | Không giảm. |
| Đối chiếu số gửi/nhận theo từng cặp sender-receiver | Khớp. |
| Kết thúc chương trình | Các worker kết thúc và chương trình thoát bình thường. |

Các số liệu trên là kết quả của một lần chạy được kiểm tra, không phải yêu cầu mọi lần chạy phải có cùng log hay cùng số lần phát hiện concurrency. Việc đối chiếu trace được thực hiện riêng; tùy chọn `--test` chạy các kiểm tra bằng `assert` ở mục 5.2.

## 6. Trả lời câu hỏi ôn tập

### 6.1. Tính NTP delay và clock offset - slide 50

Cho bốn timestamp:

```text
T0 = 1000 ms: client gửi request
T1 = 1040 ms: server nhận request
T2 = 1080 ms: server gửi reply
T3 = 1140 ms: client nhận reply
```

Network round-trip delay loại trừ thời gian server xử lý:

```text
theta = (T3 - T0) - (T2 - T1)
      = (1140 - 1000) - (1080 - 1040)
      = 140 - 40
      = 100 ms
```

Ước lượng offset của server so với client:

```text
d = ((T1 - T0) + (T2 - T3)) / 2
  = ((1040 - 1000) + (1080 - 1140)) / 2
  = (40 - 60) / 2
  = -10 ms
```

Theo giả định độ trễ hai chiều đối xứng, server chậm hơn client khoảng 10 ms; hiệu chỉnh ước lượng để client theo server là giảm 10 ms. Đây là giá trị offset tính toán; việc áp dụng điều chỉnh đồng hồ vật lý cần xử lý tính đơn điệu.

### 6.2. Đánh giá quan hệ vector - slide 51

Cho:

```text
VC(a) = [2,1,3]
VC(b) = [3,1,4]
VC(c) = [2,2,2]
```

**Câu 1: `a` có xảy ra trước `b` theo quan hệ nhân quả không?**

Có. Từng thành phần của `VC(a)` đều nhỏ hơn hoặc bằng thành phần tương ứng của `VC(b)`, và có thành phần nhỏ hơn nghiêm ngặt:

```text
2 < 3, 1 = 1, 3 < 4
=> VC(a) < VC(b)
=> a -> b
```

**Câu 2: `a` và `c` có đồng thời không?**

Có. Ở thành phần thứ hai, `1 < 2`; nhưng ở thành phần thứ ba, `3 > 2`. Do đó không có `VC(a) <= VC(c)` và cũng không có `VC(c) <= VC(a)`, suy ra `a || c`.

## 7. Đối chiếu tiêu chí đánh giá

| Tiêu chí trong đề | Tỷ trọng | Phần cài đặt đáp ứng |
| --- | --- | --- |
| Lamport clock update | 25% | `Clock.tick()` tăng local/send; `Clock.receive()` dùng `max()+1`. |
| Vector clock merge | 35% | Merge từng thành phần bằng `max`, sau đó tăng thành phần receiver. |
| Concurrency detection | 20% | `concurrent()` và log tự động dựa trên vector trước merge. |
| Code quality và logging | 20% | Đồng hồ riêng, giao tiếp qua queue, snapshot độc lập và log trạng thái sau sự kiện. |

## 8. Hạn chế và kết luận

Mô hình sử dụng ba luồng trong cùng một chương trình để minh họa ba tiến trình phân tán. Queue cung cấp kênh truyền tin trong bộ nhớ; chương trình chưa mô phỏng mất gói, lỗi node, mạng phân vùng hoặc thay đổi số lượng thành viên trong lúc chạy. Với ba tiến trình, mỗi vector gồm ba số nguyên; trong trường hợp tổng quát, chi phí lưu và truyền vector tăng theo số tiến trình `O(N)`.

Các vector cuối cùng không bắt buộc giống nhau, vì mỗi tiến trình có lịch sử sự kiện riêng và chỉ biết những gì đã được truyền qua message. Lab không yêu cầu đồng bộ tất cả vector về cùng một giá trị hay tự động giải quyết xung đột dữ liệu.

Chương trình thực hiện được ba loại sự kiện, cập nhật đúng hai loại đồng hồ và phát hiện các lịch sử đồng thời. Kết quả minh họa sự khác biệt chính: Lamport bảo toàn chiều của quan hệ nhân quả, còn vector clock cho phép phân biệt quan hệ nhân quả với sự đồng thời.
