// Package quictransport cung cấp kênh dữ liệu QUIC cho croc.
//
// Bên gửi gọi Listen để mở cổng UDP với chứng chỉ TLS tự ký tạm thời, rồi gửi
// các địa chỉ và fingerprint SHA-256 của chứng chỉ cho bên nhận trong tin nhắn
// QUIC offer, vốn chỉ đi qua kênh đã mã hóa bằng khóa PAKE. Bên nhận gọi Dial
// với fingerprint đó: chứng chỉ không khớp làm bắt tay thất bại, nên kẻ đứng
// giữa không thể chen vào dù không có CA. Mỗi stream QUIC được bọc thành
// net.Conn (xem WrapStream) để dùng lại toàn bộ giao thức truyền file của croc.
package quictransport
