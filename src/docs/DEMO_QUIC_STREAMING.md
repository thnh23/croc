# Kịch bản video demo: croc + QUIC streaming

Video 3–5 phút, quay màn hình hai máy Windows trong cùng một mạng LAN (hoặc
hotspot điện thoại). Gọi **máy A** là máy gửi, chạy cả relay; **máy B** là máy
nhận. Cảnh 2 cần hai máy thật: Windows Firewall không lọc lưu lượng loopback,
nên chặn UDP trên một máy không làm QUIC lỗi được.

## Chuẩn bị (không quay)

Trên cả hai máy, trong thư mục repo ở nhánh `quic-streaming`:

```powershell
go build -o croc.exe .
```

Máy A: lấy IP LAN (`ipconfig`), ví dụ `192.168.1.10`, và mở relay trong một
terminal riêng, để chạy suốt buổi quay:

```powershell
.\croc.exe relay --ports 9009,9010,9011,9012,9013
```

Lần đầu Windows hỏi quyền mạng cho `croc.exe`: chọn **Allow** cho mạng Private
trên cả hai máy. Ở các lệnh dưới, thay `192.168.1.10` bằng IP của máy A.

Chuẩn bị file:

- `big.bin` 1 GB trên máy A: `fsutil file createnew big.bin 1073741824`
  (file toàn byte 0, nên gửi kèm `--no-compress` để thời gian truyền là thật).
- Một video `demo.mp4` vài trăm MB trên máy A (cảnh 3 và 4).
- `ffmpeg`/`ffplay` trên cả hai máy (cảnh 3), VLC trên máy B (cảnh 4).

Bật quay màn hình, phóng to font terminal (khoảng 18–20 pt).

## Cảnh 1: gửi file 1 GB qua QUIC (khoảng 60 giây)

Máy B (nhận), chạy trước:

```powershell
.\croc.exe --relay 192.168.1.10:9009 --yes demo-quic-file
```

Máy A (gửi):

```powershell
.\croc.exe --relay 192.168.1.10:9009 --debug send --code demo-quic-file --transport quic --no-compress big.bin 2>&1 | Select-String "transport selected|Sending|100%"
```

Chỉ vào dòng `transport selected: quic (reason: explicit --transport quic, streams=4)`.
Khi xong, so hash trên hai máy:

```powershell
Get-FileHash .\big.bin -Algorithm SHA256
```

Lời thoại gợi ý: “Kênh điều khiển và bắt tay PAKE vẫn qua relay, còn dữ liệu đi
thẳng giữa hai máy bằng QUIC trên 4 stream. Hash hai bên khớp.”

## Cảnh 2: chặn UDP, croc tự về relay TCP (khoảng 60 giây)

Máy B, PowerShell **Run as Administrator**, chặn UDP đi ra của croc:

```powershell
New-NetFirewallRule -DisplayName "croc-demo-block-udp" -Direction Outbound -Protocol UDP -Program (Resolve-Path .\croc.exe).Path -Action Block
.\croc.exe --relay 192.168.1.10:9009 --yes demo-fallback
```

Máy A, dùng chế độ `auto` (chỉ `auto` mới được phép fallback; `--transport quic`
sẽ báo lỗi thay vì chuyển relay):

```powershell
.\croc.exe --relay 192.168.1.10:9009 --debug send --code demo-fallback --transport auto --no-compress big.bin 2>&1 | Select-String "transport selected|100%"
```

Chỉ vào dòng `transport selected: relay (reason: QUIC … failed: …)` xuất hiện
khoảng 3 giây sau khi bắt đầu, rồi file vẫn tới đủ. So hash như cảnh 1.

Dọn dẹp ngay sau cảnh này (máy B, Administrator):

```powershell
Remove-NetFirewallRule -DisplayName "croc-demo-block-udp"
```

## Cảnh 3: phát trực tiếp bằng croc stream (khoảng 60 giây)

Dùng **Command Prompt (cmd.exe)** để pipe nhị phân không bị PowerShell đổi mã.

Máy B (nhận), chạy trước:

```cmd
croc.exe --relay 192.168.1.10:9009 stream demo-live-stream | ffplay -fflags nobuffer -
```

Máy A (gửi):

```cmd
ffmpeg -re -i demo.mp4 -c copy -f mpegts - | croc.exe --relay 192.168.1.10:9009 stream --code demo-live-stream --transport quic
```

Video hiện trên máy B trong khoảng 1 giây và chạy theo thời gian thực. Lời thoại:
“Không có file tạm; bên nhận phát ngay khi khung đầu tiên tới. Mỗi khung được
mã hóa AEAD và đánh số, nên đảo thứ tự hay phát lại đều bị phát hiện.”

## Cảnh 4: vừa tải vừa xem, tua giữa phim (khoảng 60 giây)

Máy B (nhận), chạy trước:

```powershell
.\croc.exe --relay 192.168.1.10:9009 --yes receive --play demo-play
```

Máy A (gửi):

```powershell
.\croc.exe --relay 192.168.1.10:9009 send --code demo-play --transport quic demo.mp4
```

Máy B in `Playback URL (open in VLC/mpv): http://127.0.0.1:…`. Trong VLC chọn
**Media → Open Network Stream**, dán URL. Video phát khi file còn đang tải; kéo
thanh thời gian tới giữa phim để thấy tua vẫn chạy. Khi tải xong, croc in
`Download verified`. Nhấn Ctrl+C để dừng.

## Kết video (khoảng 30 giây)

Chiếu slide kết quả đo (thông lượng và độ trễ) và nói kết luận chính trong một
câu. Nhắc rằng số liệu có thể chạy lại bằng `python scripts/bench/bench.py`.

## Nếu có sự cố khi quay

- `room not ready` hoặc chờ mãi: dùng một code mới, hoặc chờ khoảng 1 phút để
  relay dọn phòng cũ.
- Cảnh 1 ra `transport selected: relay`: kiểm tra quyền mạng Private cho
  `croc.exe` trên cả hai máy, và hai máy cùng một mạng con.
- Cảnh 3 không có hình: thử chạy lại bên nhận trước, hoặc bỏ `-fflags nobuffer`.
