# BÀI TẬP 12 – DISTRIBUTED FILE SYSTEM (NFS/HDFS) SIMULATOR

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán |
| Họ và tên | Đinh Thiên Hiệu |
| Mã sinh viên | N23DCCN020 |
| Email trường | n23dccn020@student.ptithcm.edu.vn |

## 2. Mô tả bài tập

**Lecture 12 – Distributed File Systems**

**Lab Assignment Title — Distributed File System (NFS/HDFS) Simulator**

Theo nội dung Excel được cung cấp, phần Architecture & Core Technical Task ghi:

> Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.

Ngôn ngữ cho phép gồm Python, Java hoặc Go với Socket. Sản phẩm cần có mã nguồn Server và Client, Console Trace của RPC và báo cáo thiết kế.

Theo slide, cần xây dựng một tiến trình VFS/Metadata Manager và ba tiến trình Client, sinh File Handle, tra cứu VFS, kiểm tra mtime theo TTL, lưu hai bản sao Chunk tại các thư mục DataNode và ghi lại tương tác trên Terminal.

Bài thực hành sử dụng Python để khảo sát hai câu hỏi. Khi nào một Client thấy thay đổi vừa được Client khác lưu? Nếu một DataNode ngừng hoạt động, Server còn ghép được đúng từng byte của tệp và tạo lại bản sao hay không?

| Tiêu chí Excel | Trọng số | Minh chứng |
|---|---:|---|
| NFS File Handle & RPC VFS Lookup Implementation | 30% | TC01–TC17, kịch bản 1 |
| Close-to-Open Caching & TTL Attribute Validation | 30% | TC18–TC32, kịch bản 2–5 |
| HDFS Chunk Slicing & Replication Recovery | 25% | TC33–TC53, kịch bản 6–9 |
| Code Quality, Documentation & Design Report | 15% | Thiết kế, Console Trace, TC54–TC55, kịch bản 10 |

## 3. Cơ sở lý thuyết

Distributed File System cung cấp không gian tên dùng chung cho các tiến trình truy cập tệp qua mạng. Trong bài, VFS (Virtual File System) ánh xạ đường dẫn ảo sang File Handle. Handle là định danh mà Client có thể dùng mà không cần biết ổ đĩa hay vị trí lưu. Metadata Server quản lý bảng này cùng kích thước, phiên bản và vị trí dữ liệu.

| Khía cạnh | NFS | HDFS |
|---|---|---|
| Mục tiêu | Truy cập tệp từ xa qua giao diện hệ thống tệp | Lưu và đọc khối dữ liệu lớn trên nhiều máy |
| Định danh | File Handle sau tra cứu | Tệp được ánh xạ tới danh sách block |
| Truy cập | Client gọi RPC, có thể lưu Cache | NameNode quản lý Metadata, DataNode lưu block |
| Cơ chế vận dụng trong bài | LOOKUP, Handle, kiểm tra thuộc tính khi mở lại | Chia Chunk, lưu hai bản, tái nhân bản |

RPC biểu diễn một yêu cầu thao tác từ xa dưới dạng tên phương thức và tham số. TCP Socket cung cấp luồng byte có thứ tự. Ứng dụng phải tự xác định ranh giới từng thông điệp.

Client Cache giữ nội dung đã tải cùng thuộc tính. Cache Miss xảy ra khi chưa có dữ liệu. Cache Hit cho phép đọc cục bộ khi bản sạch còn hiệu lực. TTL là khoảng dùng lại thuộc tính trước lần xác thực kế tiếp. mtime là thời điểm sửa do Server ghi nhận. Nếu mtime hoặc Version thay đổi, Cache Invalidation buộc Client tải lại.

Close-to-Open yêu cầu người ghi công bố dữ liệu khi đóng thành công và người mở sau đó kiểm tra phiên bản trên Server. Trong mô hình POSIX nhất quán chặt, một lần đọc theo sau thao tác ghi đã hoàn thành phải quan sát được các byte vừa ghi nếu chưa bị ghi đè. Ở đây, sửa cục bộ chưa CLOSE vẫn thuộc riêng người sửa. Một Client giữ tệp mở có thể đọc bản cũ đến khi TTL hết hạn.

Chunk là một đoạn byte liên tiếp. DataNode lưu từng đoạn dưới dạng file vật lý. Replication Factor là số bản sao mục tiêu của mỗi Chunk. Replication Recovery dùng một bản còn hợp lệ để tạo lại bản thiếu tại nút khác.

## 4. Thiết kế kiến trúc hệ thống

### 4.1. Kiến trúc tổng thể

```mermaid
flowchart TB
    A["Client 1 • Cache 1"] -->|TCP| S["Metadata Server • 127.0.0.1:9000"]
    B["Client 2 • Cache 2"] -->|TCP| S
    C["Client 3 • Cache 3"] -->|TCP| S
    S --> V["VFS • Handle • Version"]
    V --> M["metadata.json"]
    V --> H["Chunk Manager"]
    H --> D1["storage/datanode_1"]
    H --> D2["storage/datanode_2"]
    H --> D3["storage/datanode_3"]
```

Bốn tiến trình có vùng nhớ riêng. Mỗi kết nối có một luồng xử lý tại Server. Menu chạy trên luồng chính, luồng nhận kết nối vẫn hoạt động trong khi chờ nhập. RLock bảo vệ thao tác dùng chung, kể cả kiểm tra Version và công bố Metadata. Việc nhập lựa chọn diễn ra ngoài khóa. Ba DataNode là ba thư mục do Server quản lý. Client không đọc chúng.

| Thành phần | Trách nhiệm |
|---|---|
| Client | Quản lý tệp mở, bản sửa, Cache và lịch sử yêu cầu |
| RPC Handler | Tách frame, kiểm tra phương thức, giữ WRITE chờ CLOSE theo kết nối |
| VFS | Tra cứu tên, kiểm tra Handle, quản lý phiên bản và Metadata |
| Chunk Manager | Chia, ghép, phân bố và phục hồi bản sao |
| DataNode | Ghi, đọc, xác minh checksum và loại bản dư khi ONLINE |
| Bộ điều phối | Giao thao tác cho ba tiến trình Client qua Pipe, đối chiếu kết quả RPC |

### 4.2. LOOKUP và OPEN lần đầu

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant V as VFS
    C->>S: LOOKUP(path)
    S->>V: Tra bảng đường dẫn
    V-->>S: Handle
    S-->>C: Handle
    C->>S: OPEN(handle)
    S-->>C: mtime, Version, size
    C->>S: READ(handle)
    S-->>C: bytes Base64 và Metadata cùng phiên bản
    C->>C: Lưu Cache
```

### 4.3. READ khi Cache Hit

```mermaid
sequenceDiagram
    participant C as Client
    participant K as Cache
    C->>K: READ tệp đang mở
    K->>K: Kiểm tra dirty và tuổi Cache
    K-->>C: Bản sạch còn hạn
    Note over C,K: Không gửi GETATTR hoặc READ, giữ nguyên mốc TTL
```

### 4.4. WRITE và CLOSE

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant D as DataNodes
    C->>C: Sửa cục bộ, dirty = true
    C->>S: WRITE(handle, Version, data)
    S-->>C: STAGED
    C->>S: CLOSE(handle)
    alt Version hợp lệ và đủ nút
        S->>D: Ghi hai bản mỗi Chunk
        D-->>S: Đọc lại và xác minh
        S->>S: Thay Metadata
        S-->>C: Version và mtime mới
        C->>C: dirty = false
    else Xung đột hoặc lỗi lưu
        S-->>C: Trả lỗi
        C->>C: Giữ bản sửa
    end
```

### 4.5. TTL và Cache Invalidation

```mermaid
sequenceDiagram
    participant A as Client 1
    participant S as Server
    participant B as Client 2
    B->>S: WRITE rồi CLOSE
    S-->>B: Commit v2
    A->>A: TTL hết hạn
    A->>S: GETATTR
    S-->>A: mtime và Version
    alt Thuộc tính đã đổi
        A->>A: Vô hiệu hóa bản cũ
        A->>S: READ
        S-->>A: Dữ liệu v2
    else Không đổi
        A->>A: Cập nhật mốc xác thực
    end
```

### 4.6. Chunk Replication

```mermaid
flowchart LR
    F["2500 bytes"] --> A["Chunk 1 • 1024"]
    F --> B["Chunk 2 • 1024"]
    F --> C["Chunk 3 • 452"]
    A --> D1[DN1]
    A --> D2[DN2]
    B --> D2
    B --> D3[DN3]
    C --> D3
    C --> D1
```

### 4.7. DataNode Failure và Recovery

```mermaid
flowchart TD
    F["DN2 OFFLINE"] --> S["Quét ID của phiên bản hiện hành"]
    S --> T{"Số bản hợp lệ ONLINE"}
    T -->|0| E["CHUNK_UNAVAILABLE khi đọc"]
    T -->|1| D{"Còn nút đích?"}
    T -->|2 hoặc hơn| K["Giữ hai bản hợp lệ"]
    D -->|Không| U["UNDER_REPLICATED"]
    D -->|Có| C["Sao chép từ nút còn tốt"]
    C --> V{"Đọc lại khớp?"}
    V -->|Có| K
    V -->|Không| U
    E --> M["Cập nhật vị trí thực"]
    K --> M
    U --> M
```

## 5. Thiết kế và triển khai thuật toán

### 5.1. RPC và Message Framing

Mỗi frame gồm độ dài payload 4 byte unsigned theo network byte order và JSON UTF-8. Hàm `recv_exact` lặp đến khi đủ số byte. Kích thước hợp lệ từ 1 byte đến 8 MiB. Kết nối bị đóng giữa frame, timeout hoặc JSON sai được xử lý riêng cho kết nối đó. Dữ liệu tệp truyền dưới dạng Base64.

Ví dụ cấu trúc yêu cầu và phản hồi lỗi tương ứng:

```json
{"request_id":"R004","client_id":"CLIENT_1","method":"LOOKUP","params":{"path":"/docs/missing.txt"}}
```

```json
{"request_id":"R004","success":false,"result":null,"error":"FILE_NOT_FOUND"}
```

Server chỉ nhận các phương thức đã đăng ký. LIST, CREATE và LOOKUP làm việc với không gian tên. OPEN, GETATTR, READ, WRITE, CLOSE, GET_FILE_INFO và GET_CHUNK_INFO nhận Handle. HELLO xác nhận dịch vụ. BEGIN, JOIN, STATUS và NODE hỗ trợ điều phối, trong đó RPC đổi trạng thái nút chỉ được dùng trong vùng thử nghiệm.

### 5.2. VFS và Metadata

| Đối tượng | Trường lưu trữ |
|---|---|
| Tệp | path, file_handle, size, mtime, version, chunk_size, sha256, chunks |
| Chunk | id, file_handle, index từ 0, size thực, nodes, sha256 |
| Cache Entry | Metadata có Handle, data, ttl, checked, dirty, opened, valid |

VFS duy trì hai bảng từ đường dẫn sang Handle và từ Handle sang thông tin tệp. Khi tạo, Server sinh UUID4 và lưu dạng hex. Ghi phiên bản mới giữ Handle, tạo ID mới cho các Chunk. Khi khởi động lại, Server nạp Metadata, dựng lại bảng tên, kiểm tra thứ tự, phục hồi và đọc kiểm chứng. Đường dẫn phải bắt đầu bằng một dấu `/`, không chứa thành phần rỗng, dấu chấm điều hướng, tên thiết bị hoặc đường dẫn ổ đĩa. Tên vật lý của Chunk chỉ lấy từ ID đã kiểm tra.

### 5.3. OPEN, READ và xác thực Cache

1. Client LOOKUP nếu chưa có Handle. Mỗi lần mở lại đều gửi OPEN dù TTL chưa hết.
2. Nếu thiếu dữ liệu hoặc thuộc tính khác, READ trả cả nội dung và Metadata trong cùng lần đọc. Client kiểm tra SHA-256 và kích thước trước khi lưu.
3. Khi đọc bản dirty, Client lấy dữ liệu đang sửa. Với bản sạch còn hạn, Cache Hit không đổi thời điểm xác thực.
4. Khi hết hạn, GETATTR so sánh cả mtime và Version. Nếu giống, chỉ cập nhật mốc xác thực. Nếu khác, đánh dấu bản cũ không hợp lệ và tải lại. Khi xác thực lỗi, Client báo lỗi và không trả dữ liệu cũ như một kết quả mới.

`Cache Age = Current Monotonic Time - Last Validation Time`

TTL hết hạn khi `Cache Age >= TTL`. Client dùng `time.monotonic()`. Đổi TTL có hiệu lực ngay cho mọi Entry hiện có. Giá trị 0 xác thực mỗi lần đọc sạch. Server dùng `max(time.time_ns(), mtime_cũ + 1)` khi sửa, đồng thời tăng Version.

### 5.4. WRITE, CLOSE và thời điểm commit

WRITE trên menu thay bộ đệm cục bộ và bật dirty. Khi đóng có sửa, Client gửi RPC WRITE mang Version cơ sở. Server giữ dữ liệu chờ theo kết nối và trả STAGED. CLOSE kiểm tra lại Version dưới khóa để phát hiện cả trường hợp có người ghi chen giữa hai RPC.

Server ghi các Chunk có ID mới, đọc lại từng bản, ghi Metadata tạm rồi dùng `os.replace` thay `metadata.json`. Đây là điểm commit. Sau đó Server cập nhật bảng trong bộ nhớ và dọn Chunk không còn tham chiếu. Nếu chuẩn bị thất bại, bảng cũ vẫn có hiệu lực. Client chỉ xóa dirty khi nhận xác nhận CLOSE. Đóng sạch không tăng Version. Nếu mất phản hồi đúng lúc commit, cần đối chiếu lại phiên bản trước khi quyết định bỏ bản cục bộ.

Khi có WRITE_CONFLICT, bản sửa vẫn ở Client. Người dùng có thể sao lại nội dung, xác nhận hủy, mở phiên bản mới và chỉnh sửa lại. Mô hình không tự hợp nhất hai bản.

### 5.5. Chia, nhân bản và ghép tệp

- `Number of Chunks = ceil(File Size / Chunk Size)`
- `Total Chunk Copies = Number of Chunks × 2` khi đủ hai nút.

Với 2.500 byte và Chunk Size 1.024, cần `ceil(2500 / 1024) = 3` Chunk, phần cuối dài `2500 - 2048 = 452` byte. Sáu bản chiếm 5.000 byte dữ liệu, chưa tính Metadata và chi phí hệ thống tệp. Tệp rỗng có 0 Chunk.

Server cắt bytes theo offset, luân phiên chọn hai nút ONLINE khác nhau. Kích thước đã dùng được lưu theo từng phiên bản. READ lấy một bản hợp lệ của mỗi Chunk theo index, kiểm tra checksum từng phần, ghép lại rồi kiểm tra tổng kích thước và SHA-256 toàn tệp. Không đọc lại từ sample_data khi gặp lỗi.

### 5.6. Phục hồi khi DN2 ngừng hoạt động

| Chunk | Trước sự cố | Ngay khi DN2 OFFLINE | Sau tái nhân bản |
|---|---|---|---|
| 1 | DN1, DN2 | DN1 (1/2) | DN1, DN3 |
| 2 | DN2, DN3 | DN3 (1/2) | DN3, DN1 |
| 3 | DN3, DN1 | DN3, DN1 (2/2) | DN3, DN1 |

Server tự quét khi thay đổi trạng thái nút và lúc khởi động. Chỉ đọc các nút ONLINE có đúng ID, độ dài và SHA-256. Khi còn một bản, Server sao chép sang nút khác, đọc lại và kiểm chứng trước khi ghi nhận vị trí. Thiếu đích thì ghi UNDER_REPLICATED. Thiếu nguồn thì READ trả CHUNK_UNAVAILABLE. Khi DN2 ONLINE trở lại, Server kiểm tra lại ID hiện hành, bổ sung bản thiếu và dọn bản dư hoặc đã lỗi thời. Việc bật nút và việc khôi phục đủ hai bản là hai kết quả riêng.

## 6. Công nghệ sử dụng

| Công nghệ | Vai trò |
|---|---|
| Python 3.10+, Windows Terminal hoặc Console Host | Chạy bốn tiến trình và hiển thị tiếng Việt |
| socket, socketserver, threading | TCP localhost, xử lý đồng thời và khóa |
| struct, json, base64 | Header 4 byte, dữ liệu UTF-8 và dữ liệu nhị phân |
| time, uuid, hashlib | TTL, mtime, định danh và SHA-256 |
| pathlib, os, tempfile | Quản lý đường dẫn, Metadata và vùng thử riêng |
| multiprocessing, subprocess | Chạy các Client riêng và mở Terminal |
| dataclasses, argparse, collections, ctypes | Cache Entry, tham số dòng lệnh, Recovery Log và tiêu đề cửa sổ |
| unittest | Kiểm thử đơn vị và tích hợp |

## 7. Cấu trúc thư mục

```text
INT1405-Lab12/
├── server.py              Server, RPC và menu quản trị
├── client.py              Client, điều khiển Cache và truyền tệp
├── protocol.py            Đóng gói frame, Base64 và lỗi
├── config.py              Host, cổng, giới hạn, tệp ban đầu
├── vfs.py                 Bảng tên và công bố Metadata
├── cache.py               Entry, điều kiện TTL
├── chunk_manager.py       Chia, ghép và tái nhân bản
├── datanode.py            Thao tác vật lý và SHA-256
├── scenarios.py           Bộ điều phối 10 kịch bản
├── launcher.py            Kiểm tra cổng và chờ HELLO
├── tests/
│   └── test_dfs.py        TC01–TC55
├── sample_data/
│   ├── file.txt
│   ├── student.txt
│   ├── large_text.txt
│   ├── example.bin
│   └── empty.txt
├── screenshots/           20 ảnh PNG
├── storage/               Server tự tạo khi chạy
│   ├── metadata.json
│   ├── datanode_1/
│   ├── datanode_2/
│   └── datanode_3/
├── start.bat
├── README.md
└── .gitignore
```

Dữ liệu mẫu dùng khi khởi tạo, reset có xác nhận, upload hoặc làm chuẩn đối chiếu. Tệp đã lưu nằm dưới dạng Chunk trong storage. Thư mục downloads và drafts chỉ phát sinh lúc tải hoặc lưu bản sửa khi thoát bất thường qua Ctrl+C/EOF. Dữ liệu runtime, cache Python và vùng tạm được loại khỏi Git.

## 8. Hướng dẫn cài đặt

1. Trên Windows, cài Python 3.10 trở lên từ bộ cài Python cho Windows. Chọn thêm Python vào PATH hoặc cài Python Launcher.
2. Mở Terminal tại INT1405-Lab12 và chạy `py -3 --version` hoặc `python --version`.
3. Kiểm tra có đủ năm tệp trong sample_data và quyền ghi trong thư mục bài tập. Không cần cài thư viện ngoài hoặc tạo requirements.txt.
4. Dùng cổng TCP 9000 trên 127.0.0.1. Nếu cổng đang bận, kiểm tra chương trình hiện tại trước khi chạy lại. Trình khởi động không tắt tiến trình khác.

## 9. Hướng dẫn chạy chương trình

### Cách 1. Chạy start.bat

Nhấp đúp `start.bat`. Trình khởi động kiểm tra Python và cổng, mở Server rồi chờ HELLO trả về PID đúng trước khi mở ba Client. Trên bản sao sạch, Server tạo VFS, 3 thư mục và 26 file Chunk từ 5 tệp mẫu ở cấu hình mặc định.

### Cách 2. Mở bốn Terminal tại thư mục bài tập

| Terminal | Lệnh |
|---|---|
| 1 | `python server.py` |
| 2 | `python client.py --id 1` |
| 3 | `python client.py --id 2` |
| 4 | `python client.py --id 3` |

Có thể thay `python` bằng `py -3`. Chờ Server in READY trước khi khởi động Client.

### Thao tác thủ công

| Bước | Thao tác |
|---|---|
| 1 | Server chọn 10 xem kết nối, 1 xem VFS, 2 xem Metadata theo đường dẫn. |
| 2 | Client 1 chọn 1 danh sách, 2 LOOKUP, 3 OPEN, 4 READ hai lần. Nhấn Enter ở câu hỏi đường dẫn để dùng `/docs/file.txt`. |
| 3 | Chọn 9 xem Cache, 11 nhập TTL 0, 1, 3, 5, 10 hoặc số giây không âm hữu hạn. Chọn 15 xem lịch sử RPC. |
| 4 | Client 2 chọn 3, 5 nhập nội dung mới, 4 đọc bản sửa, 6 rồi Enter để lưu. Client 1 đợi hết TTL rồi chọn 4. |
| 5 | Để thử mở lại, đặt TTL dài, đóng ở Client 1, sửa và lưu ở Client 2 rồi mở lại ngay ở Client 1. Chọn 8 để xem thuộc tính. |
| 6 | Chọn 7 tạo một đường dẫn mới. Chọn 13, nhập đường dẫn ảo đích rồi chọn tệp từ sample_data. Chọn 14 với tệp đã đóng để tải về downloads. Nếu đích tồn tại, đọc kỹ câu hỏi xác nhận. |
| 7 | Client chọn 12 cho `/data/example.bin`. Server chọn 4 xem phân bố, 7 kiểm tra số bản và 8 đặt Chunk Size theo byte, ví dụ 256, 512, 1024, 2048 hoặc 4096. Thay đổi áp dụng cho lần ghi sau. |
| 8 | Server chọn 3 xem nút, 5 nhập 2 để ngắt DN2. Xem 9 và 7 để kiểm tra tự phục hồi. Dùng Client chưa mở tệp để đọc lại. Chọn 6 nhập 2 để bật DN2. |
| 9 | Chọn 10 trên Client để bỏ Cache sạch đã đóng. Server chỉ cho reset bằng 12 sau xác nhận và khi không còn tệp mở. |
| 10 | Lưu các bản sửa bằng 6, thoát từng Client bằng 0, cuối cùng chọn 0 ở Server. Khi thoát Client có dirty, chọn s để lưu hoặc h để xác nhận hủy. |

### Tự động và kiểm thử

Server chọn 11, nhập 1–10 cho từng kịch bản hoặc 0 để chạy cả bộ. Có thể chạy `python scenarios.py 10` từ Terminal khác khi Server đang hoạt động. Mỗi kịch bản tạo một VFS tạm và ba tiến trình Client với Cache riêng. Kết nối điều phối giữ vùng tạm đến khi hoàn tất. Các Client thủ công tiếp tục dùng VFS chính.

Chạy `python -m unittest discover -s tests -v`. Kiểm thử tạo Server trên cổng tạm do hệ điều hành cấp, dữ liệu riêng bên trong Lab12 và tự dọn sau khi chạy. Không cần dừng Server thủ công để chạy test.

## 10. Kết quả thực nghiệm

Ảnh lấy từ Windows Console khi chạy chương trình. Các lần chạy độc lập có UUID, PID, mtime và cổng nguồn khác nhau. Kết quả được đối chiếu trong cùng một phiên.

### Khởi động và quan sát VFS

#### Hình 1. Metadata Server

![Metadata Server](screenshots/01-server.png)

Server lắng nghe tại 127.0.0.1:9000 với Chunk Size 1.024 byte và hai bản sao.

#### Hình 2. Ba Client kết nối

![Ba Client kết nối](screenshots/02-three-clients.png)

Ba kết nối HELLO được Server ghi nhận tại ba cổng nguồn riêng.

#### Hình 3. VFS Lookup Table

![VFS Lookup Table](screenshots/03-vfs-table.png)

Bảng liệt kê năm tên ảo, Handle, kích thước và Version.

### 10.1. File Handle Lookup

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra định danh dùng chung. |
| Ban đầu | VFS vừa nhập dữ liệu mẫu. |
| Thực hiện | C1 và C2 tra file.txt, C3 tra student.txt. C1 thử missing.txt. |
| Kết quả | C1 và C2 nhận cùng Handle, C3 nhận Handle khác. Tên thiếu trả FILE_NOT_FOUND. |
| Nhận xét | Bảng LIST khớp các Handle tra cứu. |

#### Hình 4. File Handle

![File Handle](screenshots/04-file-handle.png)

Đối chiếu hai lần tra cứu cùng tên, một tên khác và đường dẫn thiếu.

### 10.2. Cache Hit

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Đếm RPC khi đọc liên tiếp. |
| Ban đầu | C1 chưa có Cache, TTL 5 giây. |
| Thực hiện | LOOKUP, OPEN rồi READ hai lần. |
| Kết quả | OPEN và READ đầu tiên nạp dữ liệu. Hai lần đọc từ Cache đều tạo 0 RPC. |
| Nhận xét | Hit không gia hạn TTL. |

#### Hình 5. OPEN và READ

![OPEN và READ](screenshots/05-open-read.png)

Lần mở đầu đọc 54 byte từ Server vào Cache của Client 1.

#### Hình 6. Cache Hit

![Cache Hit](screenshots/06-cache-hit.png)

Hai lần đọc ngay sau OPEN đều không phát sinh RPC.

### 10.3. TTL Expiration

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Xác thực mà không tải lại. |
| Ban đầu | TTL 1 giây, không có ghi. |
| Thực hiện | Đọc, đợi 1,1 giây rồi đọc lại. |
| Kết quả | Chỉ phát sinh GETATTR, mtime và Version không đổi, CACHE VALIDATED. |
| Nhận xét | Giảm lưu lượng khi nội dung giữ nguyên. |

#### Hình 7. TTL Validation

![TTL Validation](screenshots/07-ttl-validation.png)

GETATTR trả thuộc tính cũ, Client giữ dữ liệu sau khi xác thực.

### 10.4. Cache Invalidation

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Lặp lại mẫu trong slide. |
| Ban đầu | C1 giữ v1, TTL 1 giây. |
| Thực hiện | C2 mở cùng Handle, sửa rồi đóng. C1 chờ 1,1 giây và đọc. |
| Kết quả | Ở hình 10, mtime từ 1798710136077683700 lên 1798710138024752600, v1 thành v2. C1 GETATTR rồi READ được đúng 36 byte C2 vừa lưu. |
| Nhận xét | Mẫu slide rút gọn bước ghi. Trong chương trình, sửa tại C2 chưa làm đổi mtime. Chỉ CLOSE thành công mới công bố dữ liệu. C1 phát hiện thay đổi bằng thuộc tính do Server trả về, không dựa vào giờ máy Client. |

#### Hình 8. Client 2 sửa tệp

![Client 2 sửa tệp](screenshots/08-client-write.png)

Bản sửa 36 byte có dirty=True trước khi đóng.

#### Hình 9. CLOSE và commit

![CLOSE và commit](screenshots/09-close-commit.png)

Server trả STAGED cho WRITE rồi xác nhận v2 tại CLOSE.

#### Hình 10. Cache Invalidation

![Cache Invalidation](screenshots/10-cache-invalidation.png)

Client 1 thấy mtime khác, nhận v2 sau một lần READ mới.

### 10.5. Close-to-Open Consistency

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra mở lại trong TTL. |
| Ban đầu | C1 đọc v1 rồi đóng, Cache còn hạn. |
| Thực hiện | C2 sửa, C3 mở trước CLOSE của C2. Sau CLOSE, C1 mở lại ngay. |
| Kết quả | C3 nhận v1 trước commit. C1 gửi OPEN và READ để nhận v2 trong vòng 5 giây. |
| Nhận xét | Mở lại phải kiểm tra dù Cache chưa hết hạn. |

#### Hình 11. Close-to-Open

![Close-to-Open](screenshots/11-close-to-open.png)

Client 3 thấy bản cũ trước commit. Client 1 mở lại trước hạn và thấy bản mới.

### 10.6. Chunk Slicing

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra biên cắt và ghép. |
| Ban đầu | example.bin có 2.500 byte, Chunk Size 1.024. |
| Thực hiện | Nhập mẫu qua VFS, lấy bảng Chunk rồi đọc từ Client khác. |
| Kết quả | Ba Chunk dài 1.024, 1.024, 452 byte, ghép lại khớp toàn bộ mẫu. |
| Nhận xét | Chunk cuối chỉ chứa số byte còn lại. |

#### Hình 12. Chunk Slicing

![Chunk Slicing](screenshots/12-chunk-slicing.png)

Ba dòng trong bảng thể hiện kích thước 1.024, 1.024 và 452 byte.

#### Hình 18. Toàn vẹn nhị phân

![Toàn vẹn nhị phân](screenshots/18-binary-integrity.png)

Client đọc tệp 2.500 byte và so sánh từng byte với mẫu.

### 10.7. Replication Factor 2

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra bản sao thật. |
| Ban đầu | Ba DataNode ONLINE. |
| Thực hiện | Đối chiếu danh sách nodes với các file đọc được và checksum từng bản. |
| Kết quả | Cả ba Chunk nhị phân có hai bản trên hai nút khác nhau. VFS chính có 13 Chunk và 26 bản vật lý cho năm tệp. |
| Nhận xét | Mỗi ID xuất hiện ở hai thư mục. Hình 14 là VFS chính, không dùng ID của vùng thử tạm để đối chiếu chéo. |

#### Hình 13. Replication Factor

![Replication Factor](screenshots/13-replication.png)

Vị trí Metadata được so với bản sao ONLINE có checksum đúng.

#### Hình 14. Chunk trên đĩa

![Chunk trên đĩa](screenshots/14-chunk-storage.png)

Danh sách file .blk và số byte lấy trực tiếp từ ba thư mục storage của VFS chính.

### 10.8. DataNode Failure

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra đọc khi mất một nút. |
| Ban đầu | Ba nút ONLINE, C3 chưa có Cache tệp. |
| Thực hiện | Tắt DN2, quan sát bản còn lại trước khi phục hồi và cho C3 OPEN. |
| Kết quả | Hai Chunk bị ảnh hưởng của example.bin còn 1/2 tại lúc phát hiện, sau phục hồi C3 phát READ và nhận đúng dữ liệu. |
| Nhận xét | Không cần truy cập DN2 khi OFFLINE. |

#### Hình 15. DataNode Failure

![DataNode Failure](screenshots/15-datanode-failure.png)

Sau khi tắt DN2, trạng thái ONLINE chỉ còn DN1 và DN3.

### 10.9. Replication Recovery

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra phục hồi và nút quay lại. |
| Ban đầu | C1 đã đọc example.bin. |
| Thực hiện | Tắt DN2, kiểm tra bản sao, đọc qua C3, bật DN2 rồi đọc qua C2. |
| Kết quả | DN1 và DN3 giữ 2/2 cho cả ba Chunk. Cả trước và sau khi DN2 trở lại đều khớp mẫu. |
| Nhận xét | Dữ liệu được xác minh trước khi thêm vị trí vào Metadata. TC51 kiểm tra riêng trường hợp có ghi mới khi DN2 OFFLINE. |

#### Hình 16. Tự động phục hồi

![Tự động phục hồi](screenshots/16-auto-recovery.png)

Các dòng RECOVERY ghi lại nguồn còn tốt và cặp nút sau khi sao chép.

#### Hình 17. Kết quả phục hồi

![Kết quả phục hồi](screenshots/17-recovery-result.png)

DN2 trở lại, phân bố vẫn đủ hai bản và Client đọc đúng dữ liệu.

### 10.10. End-to-End Demo

| Nội dung | Quan sát |
|---|---|
| Mục tiêu | Kiểm tra liên tục từ Cache đến phục hồi. |
| Ban đầu | Server sẵn sàng, ba Client mới, tệp văn bản v1. |
| Thực hiện | C1 tra cứu và đọc, C2 ghi 2.500 byte rồi đóng. C1 xác thực sau TTL, C3 mở v2. Xem bảng, tắt DN2, đọc lại qua C3 đã bỏ Cache. |
| Kết quả | Cả 10 điều kiện PASS. C3 phát READ mới và nhận đúng 2.500 byte đã lưu. |
| Nhận xét | Dữ liệu sau sự cố khớp bản mới do C2 tạo, không thể lấy từ bản mẫu ban đầu. |

#### Hình 19. End-to-End Demo

![End-to-End Demo](screenshots/19-end-to-end.png)

Bảng cuối tổng hợp mười điều kiện từ kết quả RPC và nội dung thực.

## 11. Kiểm thử và xử lý ngoại lệ

#### Hình 20. Kiểm thử tự động

![Kiểm thử tự động](screenshots/20-test-results.png)

unittest chạy 55 trường hợp và kết thúc với OK.

Lần chụp chạy Python 3.11, 55/55 kiểm thử đạt trong 23,308 giây. Thời gian có thể thay đổi theo máy. Cột thực tế ghi kết quả đối chiếu của assertion. Các ca lỗi chỉ đạt khi chương trình trả đúng lỗi hoặc giữ đúng trạng thái yêu cầu.


### A. File Handle và VFS

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC01 | Khởi tạo VFS thành công. | 5 tệp, 3 thư mục | 5 đường dẫn mẫu, 3 thư mục datanode | PASS |
| TC02 | LOOKUP tệp tồn tại. | Handle khớp Metadata | Handle của file.txt bằng giá trị trong VFS | PASS |
| TC03 | LOOKUP tệp không tồn tại. | FILE_NOT_FOUND | LOOKUP /no bị từ chối với FILE_NOT_FOUND | PASS |
| TC04 | Nhiều Client LOOKUP cùng tệp nhận cùng File Handle. | Cùng Handle | C1 và C2 tra file.txt nhận cùng UUID | PASS |
| TC05 | Hai tệp khác nhau có Handle khác nhau. | Khác Handle | file.txt và example.bin có hai UUID riêng | PASS |
| TC06 | File Handle không hợp lệ. | INVALID_HANDLE | OPEN với Handle x trả INVALID_HANDLE | PASS |
| TC07 | File Handle không thay đổi sau khi sửa nội dung tệp. | Giữ Handle | C2 sửa tệp, C1 và C2 vẫn tra được cùng ID cũ | PASS |
| TC08 | Kiểm tra Virtual Path không hợp lệ. | Từ chối đường dẫn không an toàn | Cả 7 đường dẫn sai đều trả INVALID_PATH | PASS |
| TC09 | Khởi động lại Server giữ nguyên Metadata và Handle. | Đúng Handle và byte đã lưu | Sau khi mở lại Server, Handle cũ vẫn đọc được bản sửa tiếng Việt | PASS |

### B. Socket và RPC

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC10 | Client kết nối Server thành công. | HELLO đúng dịch vụ | HELLO trả INT1405-Lab12 | PASS |
| TC11 | Ba Client kết nối đồng thời. | 3 kết nối riêng | 3 cổng nguồn và 3 kết nối đang được phục vụ | PASS |
| TC12 | Request ID và Response ID tương ứng. | ID trùng khớp | Response giữ ID Test12 | PASS |
| TC13 | Gửi nhận JSON Unicode tiếng Việt. | Khớp tiếng Việt | Giải mã đúng Đinh Thiên Hiệu | PASS |
| TC14 | Nhận frame TCP bị chia thành nhiều phần. | Nhận đủ cả header và body | LIST thành công sau 3 lần gửi từng phần | PASS |
| TC15 | Xử lý kết nối bị ngắt giữa chừng. | Server phục vụ kết nối khác | C1 ngắt giữa frame, C2 vẫn LIST được | PASS |
| TC16 | Xử lý JSON hoặc phương thức không hợp lệ. | UNKNOWN_METHOD và INVALID_JSON | Từ chối phương thức lạ và JSON chỉ có dấu mở ngoặc | PASS |
| TC17 | Nhận nhiều frame trong cùng luồng TCP. | Hai ID đúng thứ tự | Nhận A rồi B sau một lần sendall | PASS |

### C. Cache và Close-to-Open

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC18 | Cache Miss lần đầu. | Một READ và MISS | Có CACHE MISS, đếm được 1 READ | PASS |
| TC19 | Cache Hit khi TTL còn hiệu lực. | HIT, giữ mốc cũ | Nội dung và mốc checked giữ nguyên, có CACHE HIT | PASS |
| TC20 | Cache Hit không tạo READ RPC không cần thiết. | Không thêm RPC | Lịch sử RPC không tăng sau đọc | PASS |
| TC21 | TTL hết hạn, mtime không thay đổi. | Chỉ GETATTR sau thời gian thực | Đợi 1,05 giây, thêm GETATTR và CACHE VALIDATED | PASS |
| TC22 | TTL hết hạn, mtime thay đổi. | mtime tăng, GETATTR rồi READ | mtime tăng, hai RPC cuối là GETATTR và READ | PASS |
| TC23 | Cache Invalidation tải đúng dữ liệu mới. | Nhận đúng byte mới | CACHE INVALIDATED và nội dung mới khớp từng byte | PASS |
| TC24 | OPEN lại khi TTL chưa hết hạn vẫn kiểm tra Metadata. | OPEN tải mới trước hạn | C1 còn TTL nhưng mở lại đã nhận bản của C2 | PASS |
| TC25 | WRITE chưa CLOSE chưa công bố dữ liệu. | Client khác thấy bản cũ | C1 thấy bản sửa, C2 thấy nội dung ban đầu | PASS |
| TC26 | CLOSE thành công cập nhật mtime và Version. | Version +1 và mtime tăng | Version tăng một đơn vị, mtime mới lớn hơn mtime cũ | PASS |
| TC27 | CLOSE khi không sửa không thay đổi Version. | Không đổi thuộc tính | Thuộc tính lúc CLOSE giống trước CLOSE | PASS |
| TC28 | Cache của ba Client độc lập. | Ba Cache tách biệt | Chỉ C1 có dirty=True trong ba Cache | PASS |
| TC29 | TTL = 0. | Hai GETATTR | Hai lần đọc sinh hai GETATTR liên tiếp | PASS |
| TC30 | Xử lý TTL không hợp lệ. | Không nhận TTL sai | Từ chối -1, nan, inf và abc | PASS |
| TC31 | Không mất dữ liệu dirty khi ghi thất bại. | Giữ dirty, thử lại thành công | Bản sửa còn sau lỗi và xóa Cache sạch, lưu lại được khi DN2 trở lại | PASS |
| TC32 | Phát hiện hai Client ghi từ phiên bản cũ. | WRITE_CONFLICT, giữ bản sửa | C1 giữ draft sau WRITE_CONFLICT, C3 đọc được bản C2 | PASS |

### D. Chunk và Replication

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC33 | Chia file 2500 bytes thành 3 Chunk với kích thước 1024, 1024, 452. | 1024, 1024, 452 byte | Độ dài 3 file .blk là 1024, 1024 và 452 | PASS |
| TC34 | Tệp rỗng. | 0 Chunk, đọc rỗng | empty.txt trả 0 byte và 0 Chunk | PASS |
| TC35 | Tệp nhỏ hơn Chunk Size. | 1 Chunk, 9 byte | 9 byte được lưu trong một Chunk | PASS |
| TC36 | Tệp có kích thước đúng bằng Chunk Size. | 1 Chunk, 1024 byte | 1024 byte tạo đúng một Chunk | PASS |
| TC37 | Tệp có kích thước chia hết cho Chunk Size. | 2 Chunk, 2048 byte | 2048 byte tạo đúng hai Chunk | PASS |
| TC38 | Ghép Chunk đúng thứ tự. | Ghép đúng byte theo thứ tự | Đọc đúng thứ tự 1024 A, 1024 B và 452 C | PASS |
| TC39 | Bảo toàn dữ liệu nhị phân. | Khớp tệp mẫu | 2500 byte đọc qua TCP khớp example.bin | PASS |
| TC40 | Bảo toàn văn bản UTF-8 bị chia giữa các byte của ký tự. | Đọc lại đúng chữ Việt | Chữ ệ tách qua 2 Chunk được giải mã đúng | PASS |
| TC41 | Mỗi Chunk có hai bản sao trên hai DataNode khác nhau. | Đúng hai vị trí vật lý | Mỗi ID có hai file vật lý đúng như Metadata | PASS |
| TC42 | Nội dung hai bản sao giống nhau. | Hai bản khớp từng byte | Cả sáu bản khớp đoạn tương ứng của mẫu | PASS |
| TC43 | Thay đổi Chunk Size không làm hỏng tệp cũ. | Cũ 1024, mới 256 | Tệp mới dùng 256, tệp cũ 1024 vẫn đọc đúng | PASS |

### E. Failure và Recovery

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC44 | DataNode OFFLINE không tham gia đọc ghi. | DN2 không đọc, không ghi | Không gọi đường dẫn trên DN2, đọc đúng bản ghi mới | PASS |
| TC45 | Đọc từ bản sao còn hoạt động. | Đọc từ bản còn hoạt động | Chỉ còn DN1 vẫn đọc đủ 2500 byte | PASS |
| TC46 | Tự động tái nhân bản sau sự cố. | Tự tạo bản mới trên DN3 | Đã tạo file mới chứa 1024 byte đầu tại DN3 | PASS |
| TC47 | Khôi phục đủ Replication Factor = 2. | 2/2 trên DN1 và DN3 | Cả 3 Chunk của example.bin có bản tại DN1 và DN3 | PASS |
| TC48 | Không đủ DataNode để phục hồi. | UNDER_REPLICATED, còn 1 bản | Log báo thiếu bản, mỗi Chunk còn tại DN1 | PASS |
| TC49 | Không đủ DataNode để ghi. | Từ chối lưu khi chỉ còn DN1 | CLOSE trả UNDER_REPLICATED | PASS |
| TC50 | Ghi thất bại không phá hỏng tệp cũ. | Không đổi Metadata và tệp cũ | Lỗi ghi DN2 giữ nguyên Metadata, danh sách file và dữ liệu cũ | PASS |
| TC51 | DataNode hoạt động trở lại không làm ghi đè phiên bản mới. | Giữ bản mới, dọn bản cũ | Bản cũ trên DN2 được dọn, đọc được nội dung mới | PASS |
| TC52 | Mất toàn bộ bản sao hợp lệ của một Chunk phải trả lỗi rõ ràng. | CHUNK_UNAVAILABLE | Hai bản sai checksum dẫn tới CHUNK_UNAVAILABLE | PASS |
| TC53 | Kiểm tra dữ liệu trước và sau Recovery khớp byte-for-byte. | Trước và sau khớp byte | Hai lần đọc khớp mẫu, vị trí đúng sau khi bật lại DN1 | PASS |

### F. Tích hợp

| Mã | Nội dung kiểm thử | Kết quả mong đợi | Kết quả thực tế | Trạng thái |
|---|---|---|---|---|
| TC54 | Kiểm tra đủ 10 kịch bản tự động. | Cả 10 kịch bản thành công | 10/10 đạt, file.txt của vùng chính không đổi | PASS |
| TC55 | Chạy thử toàn bộ quy trình End-to-End với Server và 3 Client process độc lập. | Server và ba Client process hoàn tất E2E | Demo 10 đạt với ba PID Client riêng, Server thoát mã 0 | PASS |

TC14 chia dữ liệu gửi thành nhiều phần trên Socket. TC21 đợi theo thời gian thật. TC50 gây lỗi tại thao tác ghi một DataNode để kiểm tra rollback, vẫn dùng TCP. TC52 làm hỏng cả hai file Chunk trong vùng tạm. TC55 khởi chạy server.py trong tiến trình riêng rồi dùng ba Client process cho kịch bản tổng hợp.

Khi gặp UNDER_REPLICATED, bật lại ít nhất một nút khác, kiểm tra Log và thử CLOSE lại. Khi gặp CHUNK_UNAVAILABLE, cần tìm bản hợp lệ của đúng Chunk. Nếu tất cả bản đã mất, hệ thống không thể tái tạo dữ liệu. Không reset dữ liệu để che lỗi.

## 12. Kết luận

File Handle cho phép ba Client cùng truy cập một tệp qua VFS mà không biết đường dẫn vật lý. Cache giảm số RPC trong các lần đọc liên tiếp. TTL dài giảm số lần kiểm tra nhưng kéo dài thời gian có thể đọc bản cũ khi tệp đang mở. Close-to-Open bổ sung lần kiểm tra bắt buộc khi mở lại.

Chia tệp theo byte cho phép ghép đúng cả dữ liệu nhị phân lẫn văn bản UTF-8. Hai bản sao giúp tiếp tục đọc khi một nút ngừng hoạt động. Quá trình phục hồi cần một nguồn hợp lệ và một nút đích. Việc xác minh checksum giúp phát hiện bản hỏng trước khi dùng lại.

Mô hình chạy trên localhost, có một Metadata Server và ba thư mục DataNode trên cùng ổ đĩa. Hỏng toàn bộ ổ đĩa có thể làm mất mọi bản. Lỗi nút được kích hoạt qua menu, chưa có cơ chế kiểm tra trạng thái từ xa liên tục. Server xử lý toàn bộ tệp trong bộ nhớ, giới hạn 4 MiB và 16.384 Chunk mỗi tệp. Trạng thái OFFLINE chỉ tồn tại trong phiên Server. Chương trình mô phỏng một phần NFS và HDFS cho mục đích thực hành, chưa đáp ứng yêu cầu triển khai production.
