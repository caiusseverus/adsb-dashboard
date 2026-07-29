package rawbeast

/*
#cgo CFLAGS: -I${SRCDIR}/../../backend/native
#cgo LDFLAGS: -L${SRCDIR}/../../backend/native -ldecode -lm -Wl,-rpath,${SRCDIR}/../../backend/native
#include "decode_api.h"
*/
import "C"

import (
	"math"
	"sync"
	"unsafe"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const (
	beastTSModulus  = uint64(1) << 48
	beastTicksPerUS = 12.0
)

type DecodedFrame struct {
	DF       uint8
	IID      uint8
	ICAO     uint32
	DecodeOK bool
	Event    *protocol.RadarEvent
}

type BatchDecoder interface {
	DecodeBatch(frames []protocol.RawBeastFrame) []DecodedFrame
}

type Decoder struct {
	initOnce  sync.Once
	unwrapper TimestampUnwrapper
}

type TimestampUnwrapper struct {
	baseTicks  uint64
	lastRaw    uint64
	wrapOffset uint64
	ready      bool
}

func (u *TimestampUnwrapper) Unwrap(rawTicks uint64) float64 {
	rawTicks &= beastTSModulus - 1
	if !u.ready {
		u.baseTicks = rawTicks
		u.lastRaw = rawTicks
		u.ready = true
		return 0.0
	}
	if rawTicks < u.lastRaw {
		backward := u.lastRaw - rawTicks
		if backward > beastTSModulus/2 {
			u.wrapOffset += beastTSModulus
			u.baseTicks = rawTicks + u.wrapOffset
		}
	}
	u.lastRaw = rawTicks
	unwrapped := (rawTicks + u.wrapOffset - u.baseTicks + beastTSModulus) % beastTSModulus
	return float64(unwrapped) / beastTicksPerUS
}

func NewDecoder() *Decoder {
	return &Decoder{}
}

func (d *Decoder) ensureInit() {
	d.initOnce.Do(func() {
		C.decode_init()
	})
}

func (d *Decoder) DecodeBatch(frames []protocol.RawBeastFrame) []DecodedFrame {
	results := make([]DecodedFrame, len(frames))
	if len(frames) == 0 {
		return results
	}
	d.ensureInit()

	cFrames := make([]C.beast_frame_t, len(frames))
	cResults := make([]C.decode_result_t, len(frames))
	cStatuses := make([]C.int, len(frames))

	for i, frame := range frames {
		cFrames[i].timestamp = C.uint64_t(frame.Timestamp & 0xFFFFFFFFFFFF)
		cFrames[i].signal = C.uint8_t(frame.Signal)
		cFrames[i].msg_len = C.uint8_t(len(frame.Payload))
		switch len(frame.Payload) {
		case 7:
			cFrames[i].msg_type = C.uint8_t(0x32)
		case 14:
			cFrames[i].msg_type = C.uint8_t(0x33)
		default:
			cFrames[i].msg_type = 0
		}
		if len(frame.Payload) > 0 {
			copyLen := len(frame.Payload)
			if copyLen > 14 {
				copyLen = 14
			}
			dst := unsafe.Slice((*byte)(unsafe.Pointer(&cFrames[i].payload[0])), copyLen)
			copy(dst, frame.Payload[:copyLen])
		}
	}

	C.decode_messages_batch(
		(*C.beast_frame_t)(unsafe.Pointer(&cFrames[0])),
		C.int(len(cFrames)),
		(*C.decode_result_t)(unsafe.Pointer(&cResults[0])),
		(*C.int)(unsafe.Pointer(&cStatuses[0])),
	)

	for i, frame := range frames {
		if cStatuses[i] != 0 {
			continue
		}
		df := uint8(cResults[i].df)
		iid := uint8(cResults[i].iid)
		icao := uint32(cResults[i].addr)
		results[i] = DecodedFrame{
			DF:       df,
			IID:      iid,
			ICAO:     icao,
			DecodeOK: true,
		}
		if df != 11 || iid == 0 || icao == 0 {
			continue
		}
		arrivalUS := d.unwrapper.Unwrap(frame.Timestamp)
		signalDBFS := rawSignalToDBFS(frame.Signal)
		event := &protocol.RadarEvent{
			MsgType:   protocol.MsgRadarEvent,
			ArrivalUS: arrivalUS,
			IID:       iid,
			ICAO:      icao,
		}
		if signalDBFS != nil {
			v := *signalDBFS
			event.SignalDBFS = &v
		}
		results[i].Event = event
	}

	return results
}

func rawSignalToDBFS(raw uint8) *float32 {
	amplitude := float64(raw) / 255.0
	power := amplitude * amplitude
	if power <= 0.0 {
		return nil
	}
	value := float32(math.Round((10.0*math.Log10(power))*10.0) / 10.0)
	return &value
}
