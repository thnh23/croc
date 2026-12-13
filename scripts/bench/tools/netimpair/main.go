//go:build linux

// Command netimpair is a small user-space replacement for tc netem. It owns a
// TUN device on a router container: the kernel routes forwarded packets into
// the TUN device, netimpair applies loss, a bandwidth limit and a fixed
// one-way delay, then writes each surviving packet back to the TUN device so
// the kernel forwards it to its real destination.
//
// It exists because the Docker Desktop (WSL2) kernel is built without
// sch_netem and without NFQUEUE, so neither tc netem nor a netfilter queue can
// impair traffic there.
package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	tunSetIff = 0x400454ca
	iffTun    = 0x0001
	iffNoPI   = 0x1000
)

type packet struct {
	data    []byte
	release time.Time
}

// direction is one impaired path. Packets leave the bandwidth limiter in
// arrival order and all share the same delay, so release times never go
// backwards and the queue needs no sorting.
type direction struct {
	name     string
	queue    chan packet
	lossPct  float64
	delay    time.Duration
	rateBps  float64
	nextFree time.Time

	received, lost, overflow, sent atomic.Uint64
	bytes, maxLen                  atomic.Uint64
}

func newDirection(name string, limit int, lossPct float64, delay time.Duration, rateBps float64) *direction {
	return &direction{name: name, queue: make(chan packet, limit), lossPct: lossPct, delay: delay, rateBps: rateBps}
}

// enqueue is called only from the single reader goroutine.
func (d *direction) enqueue(data []byte, now time.Time) {
	d.received.Add(1)
	d.bytes.Add(uint64(len(data)))
	if uint64(len(data)) > d.maxLen.Load() {
		d.maxLen.Store(uint64(len(data)))
	}
	if d.lossPct > 0 && rand.Float64()*100 < d.lossPct {
		d.lost.Add(1)
		return
	}
	depart := now
	if d.rateBps > 0 {
		if d.nextFree.After(depart) {
			depart = d.nextFree
		}
		depart = depart.Add(time.Duration(float64(len(data)*8) / d.rateBps * float64(time.Second)))
		d.nextFree = depart
	}
	select {
	case d.queue <- packet{data: data, release: depart.Add(d.delay)}:
	default:
		// Tail drop, as a full router buffer would. Undo the reserved
		// serialisation time so the drop does not shape later packets.
		if d.rateBps > 0 {
			d.nextFree = d.nextFree.Add(-time.Duration(float64(len(data)*8) / d.rateBps * float64(time.Second)))
		}
		d.overflow.Add(1)
	}
}

func (d *direction) run(tun *os.File) {
	for p := range d.queue {
		if wait := time.Until(p.release); wait > 0 {
			time.Sleep(wait)
		}
		if _, err := tun.Write(p.data); err != nil {
			log.Printf("%s: write: %v", d.name, err)
			continue
		}
		d.sent.Add(1)
	}
}

func openTUN(name string) (*os.File, error) {
	fd, err := syscall.Open("/dev/net/tun", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open /dev/net/tun: %w", err)
	}
	var req struct {
		name  [16]byte
		flags uint16
		_     [22]byte
	}
	copy(req.name[:], name)
	req.flags = iffTun | iffNoPI
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), tunSetIff, uintptr(unsafe.Pointer(&req))); errno != 0 {
		syscall.Close(fd)
		return nil, fmt.Errorf("TUNSETIFF %s: %w", name, errno)
	}
	return os.NewFile(uintptr(fd), "/dev/net/tun"), nil
}

func destination(pkt []byte) (netip.Addr, bool) {
	if len(pkt) < 20 || pkt[0]>>4 != 4 {
		return netip.Addr{}, false
	}
	return netip.AddrFrom4([4]byte(pkt[16:20])), true
}

func main() {
	dev := flag.String("dev", "tun0", "TUN device to create")
	netA := flag.String("a", "", "CIDR of side A; packets to it use the A direction")
	lossPct := flag.Float64("loss", 0, "random loss in percent, applied independently in each direction")
	delay := flag.Duration("delay", 0, "one-way delay added in each direction (RTT = 2*delay)")
	rate := flag.String("rate", "100mbit", "bandwidth limit per direction (e.g. 100mbit, 1gbit, 0 for none)")
	limit := flag.Int("limit", 4000, "queue length in packets per direction before tail drop")
	flag.Parse()

	prefixA, err := netip.ParsePrefix(*netA)
	if err != nil {
		log.Fatalf("-a: %v", err)
	}
	rateBps, err := parseRate(*rate)
	if err != nil {
		log.Fatalf("-rate: %v", err)
	}
	tun, err := openTUN(*dev)
	if err != nil {
		log.Fatal(err)
	}
	toA := newDirection("to-A", *limit, *lossPct, *delay, rateBps)
	toB := newDirection("to-B", *limit, *lossPct, *delay, rateBps)
	go toA.run(tun)
	go toB.run(tun)

	log.Printf("netimpair: dev=%s loss=%.2f%% delay=%s (rtt %s) rate=%s limit=%d", *dev, *lossPct, *delay, 2**delay, *rate, *limit)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGUSR1)
	go func() {
		for s := range sig {
			for _, d := range []*direction{toA, toB} {
				log.Printf("%s: received=%d bytes=%d max_packet=%d lost=%d overflow=%d sent=%d", d.name, d.received.Load(), d.bytes.Load(), d.maxLen.Load(), d.lost.Load(), d.overflow.Load(), d.sent.Load())
			}
			if s != syscall.SIGUSR1 {
				os.Exit(0)
			}
		}
	}()

	buf := make([]byte, 65536)
	for {
		n, err := tun.Read(buf)
		if err != nil {
			log.Fatalf("read: %v", err)
		}
		dst, ok := destination(buf[:n])
		if !ok {
			continue
		}
		data := append([]byte(nil), buf[:n]...)
		if prefixA.Contains(dst) {
			toA.enqueue(data, time.Now())
		} else {
			toB.enqueue(data, time.Now())
		}
	}
}

func parseRate(s string) (float64, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" || s == "0" {
		return 0, nil
	}
	mult := 1.0
	for suffix, m := range map[string]float64{"gbit": 1e9, "mbit": 1e6, "kbit": 1e3} {
		if strings.HasSuffix(s, suffix) {
			s, mult = strings.TrimSuffix(s, suffix), m
			break
		}
	}
	var v float64
	if _, err := fmt.Sscanf(s, "%g", &v); err != nil {
		return 0, fmt.Errorf("bad rate %q", s)
	}
	return v * mult, nil
}
