# Báo cáo cá nhân — Lab 19: Lakehouse và Quản lý Dữ liệu AI có Phiên bản

## 1. Thông tin

- **Họ và tên:** Nguyễn Nhật Minh
- **Mã học viên (MSSV khóa học):** `2A202603745` (MSSV trường: `20225886`)
- **Lớp / Khóa:** K5 · L3/L4 · Track 2 · Day 19
- **Repo bài nộp:** `https://github.com/NhMinh-2610/K5-L3L4-Track2-DAY19-NguyenNhatMinh-2A202603745-Lakehouse-AI-Data`
- **Commit code và bằng chứng kiểm thử:** `a61d15b` (`a61d15b52c37b05a1c9477b74eff42b57ef64744`)
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Hệ điều hành: Windows 11 (x86_64)
  - Môi trường chuẩn tạo log nộp: CPython `3.11.18` (64-bit), `numpy==2.0.2`, `pytest==8.4.2` (khớp chính xác `lab/config/requirements.txt`)
  - Đối chiếu chéo thêm trên Python hệ thống: Python `3.13.7` (`numpy 2.5.4`, `pytest 9.2.0`)

## 2. Tóm tắt cách làm

Bài thực hành hoàn thiện toàn bộ 5 Milestone bắt buộc (M1–M5, TODO 1–6) và bài nâng cao Stretch S1 (TODO 7) trong [`lab/src/template.py`](../../lab/src/template.py) trên dữ liệu chính sách tổng hợp LogiX-VN mà không chỉnh sửa [`lab/src/lakehouse_engine.py`](../../lab/src/lakehouse_engine.py), dữ liệu gốc hay bộ kiểm thử (`FROZEN OK: 17/17`):

1. **Ghim hợp đồng tái lập (`run_manifest.json`) & Time Travel (M1):** Ghi nhận `snapshot_id` của bản dữ liệu v1 (`1001`) kèm `model_id`, `dimension`, `prompt_version`, `index_version` xuống đĩa trước khi cập nhật chính sách COD lên v2 (`1002`). Khi truy vết sự cố, đọc lại từ `snapshot_id` trong manifest để khôi phục nguyên trạng 8 chunks v1 mà không làm thay đổi `current-snapshot-id` (`1002`) của bảng hiện hành.
2. **Phân tách Direct Path và Catalog Control Plane (M2):** Đối chiếu việc đọc trực tiếp từ đường dẫn file metadata (`DirectPathTableReader` — chỉ đọc 8 dòng và chặn lệnh ghi bằng `PermissionError`) với việc ghi nguyên tử qua `LocalIcebergCatalog` (commit CAS tạo snapshot mới với 9 dòng).
3. **Vòng đời xóa 3 bước Delete-But-Still-There (M3):** Nạp chunk thu hồi pháp lý `CHUNK-RECALL-01` vào một commit/data file riêng, thực hiện `logical_delete` (ẩn khỏi snapshot mới nhưng snapshot cũ và file vật lý vẫn còn), sau đó chạy `expire_snapshots(keep_last=1)` (ngắt khả năng đọc snapshot cũ qua catalog nhưng file trên đĩa vẫn tồn tại) và cuối cùng `remove_orphan_files()` (xóa hẳn file vật lý không còn snapshot sống nào tham chiếu).
4. **Tái nhúng tăng trưởng theo khóa băm & đồng tồn tại đa chiều MRL (M4):** Xây dựng hàm `reembed_incremental` dùng khóa phức hợp `(chunk_hash, model_id, dimension)` và bảo toàn danh sách vector cũ. Nhờ đó khi cập nhật corpus v1 → v2 ở `64d` chỉ gọi embedder cho đúng 2 chunks đổi nội dung (`POL-COD-01`), và khi chuyển đổi (cutover) sang `128d` cả hai tập vector `64d` (10 hàng) và `128d` (8 hàng) cùng tồn tại song song (tổng 18 hàng).
5. **Tỉa phân vùng ở tầng Manifest (M5):** Phân nhóm corpus v1 theo `depot_id` thành 4 tệp dữ liệu riêng trong bảng phân vùng `bucket(4, depot_id)` kết hợp `truncate(2, region)`, kiểm chứng `explain_pruning` bỏ qua các tệp không khớp ngay từ thống kê phân vùng trong manifest trước khi quét dữ liệu.
6. **Nâng cấp định dạng v2 → v3 (Stretch S1):** Nâng bảng từ `format-version: 2` lên `3` (`upgrade_to_v3`), thực hiện xóa logic sinh tệp sidecar JSON mô phỏng Puffin Deletion Vector gắn với `_row_id` và kiểm chứng Time Travel xuyên hai phiên bản v2 (8 dòng) và v3 (7 dòng).

**Giới hạn của engine mô phỏng trong bài:**
- `LocalIcebergCatalog` và `LocalIcebergTable` lưu metadata/manifest bằng JSON và dữ liệu bằng NDJSON (`.jsonl`), khóa ghi cục bộ qua file lock hệ điều hành và cập nhật con trỏ bằng `os.replace`; không phải bảng Apache Iceberg/Parquet chuẩn để mở trực tiếp bằng Spark hay DuckDB, cũng không phải hệ thống REST Catalog phân tán.
- Tệp `puffin/dv-*.json` ở v3 là JSON sidecar mô phỏng vai trò Deletion Vector theo `_row_id`, không phải định dạng nhị phân Apache Puffin (Roaring Bitmap) chuẩn.
- Hàm `bucket_transform` dùng băm ổn định `MD5` thay vì `Murmur3_x86_32` của đặc tả Iceberg chuẩn.
- `DeterministicMrlEmbedder` tạo vector đơn vị xác định từ SHA-256 của token để đếm chính xác số lần gọi `embed()`, không tải mô hình ngôn ngữ `Qwen3-Embedding` thực và không đánh giá ngữ nghĩa truy hồi.

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [`lab/src/template.py`](../../lab/src/template.py) (commit `a61d15b`)
- **Bằng chứng kiểm thử và manifest:**
  - Core autograder (`8 passed, 2 deselected`): [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
  - Edge cases & FROZEN (`20 passed`): [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
  - Stretch S1 (`2 passed, 8 deselected`): [`lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt)
  - Run manifest thực tế từ M1: [`lab/results/run_manifest.json`](../../lab/results/run_manifest.json)

### M1 — Time Travel và Run Manifest

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -k m1 -q
  ```
- **Hành vi quan sát & kết quả thực chạy:**
  - Nạp 8 chunks từ `logix_corpus_v1.json` (kèm `chunk_hash` SHA-256) tạo snapshot `snap_v1 = 1001`.
  - Ghi [`lab/results/run_manifest.json`](../../lab/results/run_manifest.json) ghim `snapshot_id = 1001`, `model_id = "Qwen3-Embedding-0.6B-LocalZeroKey"`, `dimension = 64`, `prompt_version = "ops-assistant-v2.3"`, `index_version = "cosine-mrl64-v1"`.
  - Cập nhật `logix_corpus_v2_update.json` qua `replace_rows_by_key(..., key_field="chunk_id")` tạo `snap_v2 = 1002`.
  - Đọc lại `run_manifest.json` từ đĩa và gọi `table.read_rows(snapshot_id=1001)` thu được văn bản `CHUNK-COD-01A` chứa mức phí cũ **`1.5%`** (`"Chinh sach thu ho COD LogiX-VN v1: Phi dich vu COD ap dung la 1.5%..."`) và đủ 8 mã `historical_chunk_hashes`.
  - Đọc `table.read_rows()` ở trạng thái mới nhất thu được mức phí mới **`2.0%`** (`"...cap nhat thanh 2.0% gia tri don hang..."`).
  - Sau thao tác đọc Time Travel, `table.current_snapshot_id` vẫn giữ nguyên là `1002` (`read_did_not_rollback = True`), chứng minh Time Travel chỉ là truy vấn đọc theo phiên bản lịch sử chứ không rollback con trỏ bảng hiện tại.
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/run_manifest.json`](../../lab/results/run_manifest.json), [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (commit `a61d15b`).

### M2 — Direct Path và Catalog

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -k m2 -q
  ```
- **Hành vi quan sát & kết quả thực chạy:**
  - Sau khi nạp 8 chunks v1 (`snap_before = 1001`), khởi tạo `DirectPathTableReader(table.metadata_path)` đọc trực tiếp được `direct_read_count = 8` dòng.
  - Khi gọi `direct_reader.write_rows([extra_chunk])`, reader ném `PermissionError` (`direct_write_blocked = True`) do truy cập file trực tiếp không có cơ chế quản lý khóa/con trỏ phiên bản nguyên tử.
  - Khi tải bảng qua `catalog.load_table("logix.policy_chunks")` và gọi `append_rows([extra_chunk])`, Catalog thực hiện `compare_and_swap` nâng version metadata và tạo `snap_after = 1002` (`catalog_snapshot_advanced = True`), số dòng đọc lại tăng lên `catalog_count_after_write = 9`.
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (commit `a61d15b`).

### M3 — Delete-But-Still-There

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -k m3 -q
  ```
- **Hành vi quan sát & kết quả thực chạy:**
  - Nạp 8 chunks v1 (`snap = 1001`), sau đó nạp riêng `logix_recalled_chunk.json` (`CHUNK-RECALL-01`) ở một lượt commit độc lập (`snap_before_delete = 1002`) tạo tệp vật lý riêng `recall_file` (`data/part-*.jsonl`).
  - **Bước 1 — Sau `logical_delete(["CHUNK-RECALL-01"])` (`snap = 1003`):**
    - Đọc bản mới nhất không còn `CHUNK-RECALL-01` (`present_in_latest = False`).
    - Đọc Time Travel tại `snapshot_id=1002` vẫn thấy `CHUNK-RECALL-01` (`present_in_prior_snapshot = True`).
    - Kiểm tra `recall_file.exists()` vẫn là `True` (`physical_file_exists_after_delete = True`) vì snapshot mới chỉ bỏ tham chiếu manifest chứa tệp đó chứ không xóa tệp trên đĩa.
  - **Bước 2 — Sau `expire_snapshots(keep_last=1)`:**
    - Các snapshot cũ (`1001`, `1002`) bị loại khỏi danh sách `snapshots` trong metadata hiện hành; gọi `table.read_rows(snapshot_id=1002)` phát sinh `KeyError` (`prior_snapshot_readable_after_expire = False`).
    - Tuy nhiên `recall_file.exists()` trên ổ đĩa vẫn là `True` (`physical_file_exists_after_expire_before_orphan = True`) vì thao tác expire chỉ cập nhật metadata.
  - **Bước 3 — Sau `remove_orphan_files()`:**
    - Engine đối chiếu toàn bộ tệp trong `data/` với tập tệp đang được các snapshot sống tham chiếu, phát hiện tệp mồ côi của chunk thu hồi và gọi `unlink()` (`len(removed_orphan_files) == 1`). Lúc này `recall_file.exists()` mới chuyển thành `False` (`physical_file_exists_after_orphan_cleanup = False`).
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (commit `a61d15b`).

### M4 — Hash-Keyed Incremental Re-Embed

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -k m4 -q
  ```
- **Hành vi quan sát & kết quả thực chạy:**
  - **Lượt 1 (Corpus v1, `64d`):** Chưa có embedding nào trong danh sách nên embedder được gọi `initial_embed_calls = 8` lần cho 8 chunks ban đầu (tạo 8 hàng vector `64d`).
  - **Lượt 2 (Cập nhật Corpus v2, `64d`):** Giữa v1 và v2 chỉ có tài liệu `POL-COD-01` (`CHUNK-COD-01A`, `CHUNK-COD-01B`) thay đổi văn bản làm đổi `chunk_hash`; 6 chunks còn lại giữ nguyên `chunk_hash` nên khớp khóa `(chunk_hash, model_id, 64)` đã có. Kết quả `incremental_embed_calls = 2` (tiết kiệm 75% số lần nhúng) và giữ nguyên các hàng cũ (tổng 10 hàng `64d`).
  - **Lượt 3 (Cutover chiều MRL sang `128d` trên Corpus v2):** Toàn bộ 8 chunks v2 chưa có khóa với `dimension = 128` nên gọi `cutover_dim128_calls = 8` lần. Do hàm sao chép nguyên trạng `existing_embeddings` trước khi nối thêm bản ghi mới, tổng số hàng vector là `total_embedding_rows = 18` (`8 + 2 + 8`) và đồng thời tồn tại cả hai chiều `64` và `128` (`has_both_dim64_and_dim128 = True`), cho phép chuyển đổi index an toàn không làm gián đoạn truy vấn đang dùng index `64d`.
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (commit `a61d15b`).

### M5 — Partition Pruning

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -k m5 -q
  ```
- **Hành vi quan sát & giải thích plan lọc `HN-CG` và vùng `HN`:**
  - Bảng `logix.policy_chunks_partitioned` dùng `partition_spec={"depot_buckets": 4, "region_truncate": 2}` và ghi 4 nhóm bưu cục thành 4 tệp dữ liệu riêng (`total_files = 4`) với thống kê phân vùng lưu ngay trong từng manifest:
    - File 1 (`HN-CG`, `HN-NORTH`): `depot_buckets = [1]`, `region_prefixes = ["HN"]`
    - File 2 (`HN-DD`, `HN-CENTRAL`): `depot_buckets = [0]`, `region_prefixes = ["HN"]`
    - File 3 (`SG-Q1`, `SG-SOUTH`): `depot_buckets = [0]`, `region_prefixes = ["SG"]`
    - File 4 (`DN-HC`, `DN-CENTRAL`): `depot_buckets = [3]`, `region_prefixes = ["DN"]`
  - **Khi lọc theo cả vùng `HN` và bưu cục `HN-CG` (`explain_pruning(region_prefix="HN", depot_id="HN-CG")`):**
    - Điều kiện mục tiêu là `target_prefix = "HN"` và `target_bucket = 1`.
    - Ở tầng manifest, File 2 bị loại do `bucket 0 != 1`, File 3 bị loại do `bucket 0 != 1` và `"SG" != "HN"`, File 4 bị loại do `bucket 3 != 1` và `"DN" != "HN"`.
    - Kết quả: `total_files = 4`, **`files_pruned = 3`**, **`files_scanned = 1`**, trả đúng `matched_chunk_ids = ["CHUNK-COD-01A", "CHUNK-COD-01B"]`.
  - **Khi chỉ lọc theo vùng `HN` (`explain_pruning(region_prefix="HN")`):**
    - Điều kiện mục tiêu chỉ kiểm tra `target_prefix = "HN"`. Engine bỏ qua 2 tệp miền Nam và miền Trung (`SG-Q1`, `DN-HC` -> **`files_pruned = 2`**) và chỉ quét 2 tệp miền Bắc (`HN-CG`, `HN-DD` -> **`files_scanned = 2`**), trả về 4 chunks (`CHUNK-COD-01A`, `CHUNK-COD-01B`, `CHUNK-CUS-02A`, `CHUNK-CUS-02B`). Đáng chú ý, dù `HN-DD` và `SG-Q1` cùng rơi vào `bucket = 0` do đụng độ băm, điều kiện `truncate(2, region)` vẫn tách biệt và tỉa chính xác tệp `SG-Q1`.
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (commit `a61d15b`).

### Stretch S1: v2→v3 (tùy chọn, +5)

- **Lệnh kiểm tra:**
  ```bash
  python lab/tools/test_lab.py lab/tests/autograder -m stretch -q
  ```
- **Hành vi quan sát & kết quả thực chạy:**
  - Tạo bảng `logix.policy_v2_to_v3` ở `format_version=2`, nạp 8 chunks v1 tạo `snap_v2 = 1001`.
  - Gọi `table.upgrade_to_v3()` nâng `format-version` lên `3` và bật cờ `row-lineage-enabled = True` (`format_version_after_upgrade = 3`).
  - Gọi `table.logical_delete(["CHUNK-SLA-04B"])` tạo `snap_v3 = 1002`. Thay vì tạo positional delete file kiểu v2, engine sinh tệp sidecar `puffin/dv-*.json` (`puffin_dv_created = True`) ghi nhận `"deleted_row_ids": [8]` tham chiếu tới tệp dữ liệu gốc mà không ghi lại tệp dữ liệu.
  - Đọc Time Travel tại `snap_v2` trả về `v2_snapshot_count = 8` dòng; đọc tại `snap_v3` trả về `v3_snapshot_count = 7` dòng (độ lệch đúng 1 chunk đã xóa) và cả 7 dòng đều bảo toàn định danh dòng ổn định `_row_id` (`row_ids_present = True`).
- **Đường dẫn bằng chứng:** [`lab/src/template.py`](../../lab/src/template.py), [`lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt) (commit `a61d15b`).

## 4. Quyết định kỹ thuật

**Quyết định chọn phân tích:** Thiết kế cấu trúc khóa phức hợp `(chunk_hash, model_id, dimension)` kết hợp chính sách **append-only bảo toàn vector cũ** trong `reembed_incremental` (Milestone 4).

- **Đầu vào và đầu ra:**
  - Đầu vào gồm danh sách `chunks` của phiên bản tài liệu đích, danh sách `existing_embeddings` đang lưu trữ, đối tượng `embedder`, tên mô hình `model_id` và số chiều MRL `dimension`.
  - Đầu ra là danh sách hợp nhất chứa nguyên vẹn mọi bản ghi cũ trong `existing_embeddings` cộng thêm các bản ghi vector mới sinh cho những bộ ba `(chunk_hash, model_id, dimension)` chưa từng xuất hiện.
- **Đánh đổi kỹ thuật (Trade-offs):**
  - *Ưu điểm:* Khi tài liệu nghiệp vụ cập nhật cục bộ (chỉ 2/8 chunks đổi nội dung ở `POL-COD-01`), chi phí gọi mô hình embedding giảm từ $O(N)$ xuống $O(\Delta N)$ (2 lần thay vì 8 lần). Quan trọng hơn, khi nâng cấp chiều vector (`64d` → `128d`) hoặc đổi model, việc không ghi đè/xóa các hàng `64d` cho phép thực hiện **blue-green index cutover** và đối sánh truy hồi (A/B evaluation) cùng với Time Travel về các `run_manifest.json` cũ mà không phải tính lại vector lịch sử.
  - *Chi phí đánh đổi:* Dung lượng lưu trữ bảng vector tăng tuyến tính theo số phiên bản nội dung và cấu hình chiều (`18` hàng thay vì `8` hàng hiện hành), đòi hỏi ở môi trường thực tế phải định kỳ dọn dẹp (compaction / retention GC) các tổ hợp `(model_id, dimension)` hoặc `chunk_hash` không còn nằm trong bất kỳ snapshot/index đang phục vụ nào.
- **Phân biệt Production với Engine mô phỏng:**
  - Trong production (Apache Iceberg trên S3/GCS + DuckDB Iceberg / Spark + Qwen3-Embedding thực tế), bảng dữ liệu lưu dưới dạng cột Parquet nén, catalog dùng giao thức REST OpenAPI CAS trên cơ sở dữ liệu giao dịch (Postgres/Nessie/Polaris), Deletion Vector v3 đóng gói nhị phân chuẩn Puffin với Roaring Bitmap, và vector được nạp từ GPU inference server rồi đánh chỉ mục HNSW/DiskANN theo snapshot. Trong Lab 19, engine dùng JSON/JSONL trên filesystem cục bộ và vector băm từ token để cô lập và kiểm chứng tất định (deterministic, zero-key) đúng các bất biến kiến trúc quản trị phiên bản dữ liệu AI.

## 5. Khó khăn và cách xử lý

1. **Lỗi giới hạn đường dẫn `MAX_PATH` (260 ký tự) trên Windows và tương thích wheel `numpy==2.0.2`:**
   - *Hiện tượng & cách tái hiện:* Thư mục repo nằm sâu trong đường dẫn OneDrive dài 181 ký tự. Khi chạy `python -m venv .venv` bằng Python `3.13.7`, `numpy==2.0.2` chưa có prebuilt wheel cho `cp313` nên `pip` kích hoạt biên dịch nguồn qua Meson và dừng lỗi thiếu trình biên dịch C/MSVC. Khi chuyển sang tạo `.venv` bằng CPython `3.11.18` ngay bên trong repo để dùng binary wheel `cp311`, đường dẫn tới tệp `libscipy_openblas64_*.dll` trong `.venv\Lib\site-packages\numpy.libs\` dài 274 ký tự (vượt ngưỡng `MAX_PATH = 260` của Windows khi chưa bật `LongPathsEnabled`), gây `OSError: [Errno 2] No such file or directory`.
   - *Cách xử lý & kiểm tra lại:* Khởi tạo môi trường ảo CPython `3.11.18` tại đường dẫn ngắn ngoài OneDrive để cài đặt chính xác binary wheel `numpy==2.0.2` và `pytest==8.4.2` theo `lab/config/requirements.txt`, đồng thời xóa thư mục `.venv` lỗi trong repo. Khi chạy lại toàn bộ `check_frozen.py`, `pytest-core` (8/8), `pytest-stretch` (2/2), `pytest-edge` (20/20) và `test_content_scope` (5/5), tất cả đều đạt 100% và log hoàn toàn sạch cảnh báo plugin ngoài.
2. **Nhầm lẫn mã định danh học viên trên tên tệp báo cáo nháp ban đầu:**
   - *Hiện tượng:* Bản nháp trước đó đặt tên báo cáo theo MSSV trường (`20225886`) thay vì mã học viên khóa học (`2A202603745`) đang dùng trong tên repo `K5-L3L4-Track2-DAY19-NguyenNhatMinh-2A202603745-Lakehouse-AI-Data` và thiếu cấu trúc 7 mục chuẩn của mẫu `MSSV_HoTen.md`.
   - *Cách xử lý:* Đổi tên tệp báo cáo thành `report/individual/2A202603745_NguyenNhatMinh.md` khớp quy ước `docs/SUBMISSION.md`, ghi rõ cả hai mã để đối chiếu minh bạch và bổ sung đầy đủ 7 mục kèm liên kết bằng chứng.

## 6. Tự đánh giá và sử dụng AI

### Đối chiếu với `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Trạng thái tự kiểm | Bằng chứng đối chiếu |
| --- | ---: | --- | --- |
| CP1 / M1 — Time Travel và Run Manifest (Bắt buộc) | 25 | Đạt 2/2 test | `build_run_manifest`, `run_time_travel_proof`; đọc `1.5%` ở snapshot `1001` và `2.0%` ở snapshot `1002`, không rollback; có [`run_manifest.json`](../../lab/results/run_manifest.json) và [`pytest-core.txt`](../../lab/results/pytest-core.txt). |
| CP2 / M2 — Direct Path và Catalog | 10 | Đạt 1/1 test | `run_direct_vs_catalog_drill`; direct path đọc 8 dòng và chặn ghi (`PermissionError`), catalog ghi dòng thứ 9 và tăng snapshot; [`pytest-core.txt`](../../lab/results/pytest-core.txt). |
| CP3 / M3 — Delete-But-Still-There (Bắt buộc) | 25 | Đạt 2/2 test | `run_delete_but_still_there_drill`; kiểm chứng đủ 3 pha `logical_delete` → `expire_snapshots` → `remove_orphan_files`; [`pytest-core.txt`](../../lab/results/pytest-core.txt). |
| CP4 / M4 — Hash-Keyed Incremental Re-Embed (Bắt buộc) | 25 | Đạt 2/2 test | `reembed_incremental`; số lượt gọi embedder `8 → 2 → 8`, tổng `18` hàng đồng tồn tại `64d` và `128d`; [`pytest-core.txt`](../../lab/results/pytest-core.txt). |
| CP5 / M5 — Partition Pruning | 15 | Đạt 1/1 test | `run_partition_pruning_drill`; 4 tệp theo depot, tỉa 3 tệp khi lọc `HN` + `HN-CG` (tỉa 2 tệp khi lọc vùng `HN`), trả đúng `CHUNK-COD-01A`, `CHUNK-COD-01B`; [`pytest-core.txt`](../../lab/results/pytest-core.txt). |
| **Tổng điểm chính (Core)** | **100** | **8/8 test core đạt** | Đạt đầy đủ 3 điều kiện bắt buộc M1, M3, M4 và `FROZEN OK: 17/17`. |
| Stretch S1 — Iceberg v2→v3 (Bonus tách riêng) | +5 | Đạt 2/2 test stretch | `run_v2_to_v3_upgrade_drill`; nâng v2→v3, sinh sidecar `puffin/dv-*.json`, giữ `_row_id`, đọc snapshot v2 (8 dòng) và v3 (7 dòng); [`pytest-stretch.txt`](../../lab/results/pytest-stretch.txt). |

- **Các mục chưa đạt hoặc lưu ý:** Không có test nào chưa đạt trên máy cục bộ (`8/8` core, `2/2` stretch, `20/20` edge/FROZEN). Điểm chính thức và phần vấn đáp trực tiếp do giảng viên/TA đánh giá theo [`docs/RUBRIC.md`](../../docs/RUBRIC.md).

### Khai báo sử dụng AI và cách tự kiểm chứng

- **Công cụ AI đã sử dụng:** Codex và Google Antigravity.
- **Mục đích và phạm vi hỗ trợ:** Hỗ trợ rà soát yêu cầu đề bài, hoàn thiện và chuẩn hóa định dạng mã nguồn các hàm TODO 1–7 trong `lab/src/template.py`, chẩn đoán lỗi `MAX_PATH` / phiên bản wheel khi cài đặt `numpy==2.0.2` trên Windows, chạy lại bộ kiểm thử thực tế và tổng hợp cấu trúc số liệu cho bản báo cáo này.
- **Cách kiểm chứng:** Tất cả tệp bằng chứng trong `lab/results/` (`pytest-core.txt`, `pytest-edge.txt`, `pytest-stretch.txt`, `run_manifest.json`) đều được sinh trực tiếp từ việc chạy chương trình thật trên máy (không chỉnh sửa tay kết quả log), đối chiếu `python lab/tools/check_frozen.py` đạt `17/17` file nguyên vẹn, và trích xuất trực tiếp đầu ra từng hàm M1–M5, S1 để kiểm tra từng điều kiện biên trước khi nộp và vấn đáp.

## 7. Tài liệu tham khảo

1. Tài liệu nội bộ của bài thực hành trong repo: [`docs/student_guide.md`](../../docs/student_guide.md), [`docs/exercises.md`](../../docs/exercises.md), [`docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`docs/RUBRIC.md`](../../docs/RUBRIC.md), [`docs/RULES.md`](../../docs/RULES.md), [`docs/references/README.md`](../../docs/references/README.md) và [`docs/references/duckdb/iceberg_duckdb_reference.sql`](../../docs/references/duckdb/iceberg_duckdb_reference.sql).
2. Apache Iceberg Table Specification (Format Versions 2 & 3, Manifests, Partition Transforms, Row Lineage): https://iceberg.apache.org/spec/
3. Apache Iceberg Puffin Specification (Deletion Vectors): https://iceberg.apache.org/puffin-spec/
