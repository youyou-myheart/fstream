package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strconv"
	"sync"
	"time"
)

// Kafka API keys supported by the built-in Kafka Wire Protocol v0/v1 gateway.
const (
	KafkaAPIProduce         int16 = 0
	KafkaAPIFetch           int16 = 1
	KafkaAPIListOffsets     int16 = 2
	KafkaAPIMetadata        int16 = 3
	KafkaAPIOffsetCommit    int16 = 8
	KafkaAPIOffsetFetch     int16 = 9
	KafkaAPIFindCoordinator int16 = 10
	KafkaAPIJoinGroup       int16 = 11
	KafkaAPIHeartbeat       int16 = 12
	KafkaAPILeaveGroup      int16 = 13
	KafkaAPISyncGroup       int16 = 14
	KafkaAPIApiVersions     int16 = 18
)

// KafkaServer exposes a Kafka binary TCP wire-protocol subset directly backed by *Broker.
type KafkaServer struct {
	broker   *Broker
	host     string
	port     int32
	listener net.Listener
	wg       sync.WaitGroup
}

func StartKafkaServer(ctx context.Context, addr string, b *Broker) (*KafkaServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	tcpAddr := ln.Addr().(*net.TCPAddr)
	host := tcpAddr.IP.String()
	if host == "" || host == "::" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	ks := &KafkaServer{
		broker:   b,
		host:     host,
		port:     int32(tcpAddr.Port),
		listener: ln,
	}
	ks.wg.Add(1)
	go func() {
		defer ks.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			ks.wg.Add(1)
			go func(c net.Conn) {
				defer ks.wg.Done()
				defer c.Close()
				ks.serveConn(ctx, c)
			}(conn)
		}
	}()
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	return ks, nil
}

func (ks *KafkaServer) Addr() string { return ks.listener.Addr().String() }

func (ks *KafkaServer) Close() error {
	err := ks.listener.Close()
	ks.wg.Wait()
	return err
}

func (ks *KafkaServer) serveConn(ctx context.Context, c net.Conn) {
	var lenBuf [4]byte
	for {
		if _, err := io.ReadFull(c, lenBuf[:]); err != nil {
			return
		}
		size := int(binary.BigEndian.Uint32(lenBuf[:]))
		if size < 8 || size > 32<<20 {
			return
		}
		frame := make([]byte, size)
		if _, err := io.ReadFull(c, frame); err != nil {
			return
		}
		apiKey := int16(binary.BigEndian.Uint16(frame[0:2]))
		apiVer := int16(binary.BigEndian.Uint16(frame[2:4]))
		corrID := int32(binary.BigEndian.Uint32(frame[4:8]))
		r := bytes.NewReader(frame[8:])
		// Skip client_id string
		_, _ = readKafkaString(r)

		body := ks.dispatch(ctx, apiKey, apiVer, r)
		resp := make([]byte, 8+len(body))
		binary.BigEndian.PutUint32(resp[0:4], uint32(4+len(body)))
		binary.BigEndian.PutUint32(resp[4:8], uint32(corrID))
		copy(resp[8:], body)
		if _, err := c.Write(resp); err != nil {
			return
		}
	}
}

func readKafkaString(r *bytes.Reader) (string, error) {
	var l int16
	if err := binary.Read(r, binary.BigEndian, &l); err != nil {
		return "", err
	}
	if l <= 0 {
		return "", nil
	}
	buf := make([]byte, l)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func readKafkaBytes(r *bytes.Reader) ([]byte, error) {
	var l int32
	if err := binary.Read(r, binary.BigEndian, &l); err != nil {
		return nil, err
	}
	if l <= 0 {
		return nil, nil
	}
	buf := make([]byte, l)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func writeKafkaString(w *bytes.Buffer, s string) {
	_ = binary.Write(w, binary.BigEndian, int16(len(s)))
	w.WriteString(s)
}

func writeKafkaBytes(w *bytes.Buffer, b []byte) {
	if b == nil {
		_ = binary.Write(w, binary.BigEndian, int32(-1))
		return
	}
	_ = binary.Write(w, binary.BigEndian, int32(len(b)))
	w.Write(b)
}

func (ks *KafkaServer) dispatch(ctx context.Context, apiKey, apiVer int16, r *bytes.Reader) []byte {
	switch apiKey {
	case KafkaAPIApiVersions:
		return ks.handleApiVersions()
	case KafkaAPIMetadata:
		return ks.handleMetadata(r)
	case KafkaAPIProduce:
		return ks.handleProduce(ctx, r)
	case KafkaAPIFetch:
		return ks.handleFetch(ctx, r)
	case KafkaAPIListOffsets:
		return ks.handleListOffsets(ctx, apiVer, r)
	case KafkaAPIOffsetCommit:
		return ks.handleOffsetCommit(ctx, r)
	case KafkaAPIOffsetFetch:
		return ks.handleOffsetFetch(ctx, r)
	case KafkaAPIFindCoordinator:
		return ks.handleFindCoordinator(r)
	case KafkaAPIJoinGroup:
		return ks.handleJoinGroup(ctx, r)
	case KafkaAPIHeartbeat:
		return ks.handleHeartbeat(ctx, r)
	case KafkaAPILeaveGroup:
		return ks.handleLeaveGroup(ctx, r)
	case KafkaAPISyncGroup:
		return ks.handleSyncGroup(ctx, r)
	default:
		var out bytes.Buffer
		_ = binary.Write(&out, binary.BigEndian, int16(35)) // UNSUPPORTED_VERSION
		return out.Bytes()
	}
}

func (ks *KafkaServer) handleApiVersions() []byte {
	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, int16(0)) // error_code
	supported := [][3]int16{
		{KafkaAPIProduce, 0, 2},
		{KafkaAPIFetch, 0, 2},
		{KafkaAPIListOffsets, 0, 1},
		{KafkaAPIMetadata, 0, 1},
		{KafkaAPIOffsetCommit, 0, 2},
		{KafkaAPIOffsetFetch, 0, 2},
		{KafkaAPIFindCoordinator, 0, 1},
		{KafkaAPIJoinGroup, 0, 1},
		{KafkaAPIHeartbeat, 0, 1},
		{KafkaAPILeaveGroup, 0, 1},
		{KafkaAPISyncGroup, 0, 1},
		{KafkaAPIApiVersions, 0, 2},
	}
	_ = binary.Write(&out, binary.BigEndian, int32(len(supported)))
	for _, s := range supported {
		_ = binary.Write(&out, binary.BigEndian, s[0])
		_ = binary.Write(&out, binary.BigEndian, s[1])
		_ = binary.Write(&out, binary.BigEndian, s[2])
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleMetadata(r *bytes.Reader) []byte {
	var reqCount int32
	_ = binary.Read(r, binary.BigEndian, &reqCount)
	filter := make(map[string]bool)
	for i := int32(0); i < reqCount; i++ {
		if t, err := readKafkaString(r); err == nil && t != "" {
			filter[t] = true
		}
	}
	topics := ks.broker.ListTopics()
	var matched []TopicConfig
	for _, tc := range topics {
		if len(filter) == 0 || filter[tc.Name] {
			matched = append(matched, tc)
		}
	}

	var out bytes.Buffer
	// Brokers array (1 broker: node_id=1)
	_ = binary.Write(&out, binary.BigEndian, int32(1))
	_ = binary.Write(&out, binary.BigEndian, int32(1))
	writeKafkaString(&out, ks.host)
	_ = binary.Write(&out, binary.BigEndian, ks.port)

	// Topics metadata
	_ = binary.Write(&out, binary.BigEndian, int32(len(matched)))
	for _, tc := range matched {
		_ = binary.Write(&out, binary.BigEndian, int16(0)) // error_code
		writeKafkaString(&out, tc.Name)
		_ = binary.Write(&out, binary.BigEndian, int32(tc.Partitions))
		for p := 0; p < tc.Partitions; p++ {
			_ = binary.Write(&out, binary.BigEndian, int16(0)) // error
			_ = binary.Write(&out, binary.BigEndian, int32(p))
			_ = binary.Write(&out, binary.BigEndian, int32(1)) // leader
			_ = binary.Write(&out, binary.BigEndian, int32(1)) // replicas count
			_ = binary.Write(&out, binary.BigEndian, int32(1))
			_ = binary.Write(&out, binary.BigEndian, int32(1)) // isr count
			_ = binary.Write(&out, binary.BigEndian, int32(1))
		}
	}
	return out.Bytes()
}

func decodeKafkaMessageSet(raw []byte) []Record {
	var recs []Record
	r := bytes.NewReader(raw)
	for r.Len() >= 12 {
		var off int64
		var msgSize int32
		if binary.Read(r, binary.BigEndian, &off) != nil || binary.Read(r, binary.BigEndian, &msgSize) != nil {
			break
		}
		if msgSize <= 0 || int(msgSize) > r.Len() {
			break
		}
		msg := make([]byte, msgSize)
		if _, err := io.ReadFull(r, msg); err != nil {
			break
		}
		mr := bytes.NewReader(msg)
		var crc uint32
		var magic, attrs byte
		_ = binary.Read(mr, binary.BigEndian, &crc)
		_ = binary.Read(mr, binary.BigEndian, &magic)
		_ = binary.Read(mr, binary.BigEndian, &attrs)
		var ts int64
		if magic >= 1 {
			_ = binary.Read(mr, binary.BigEndian, &ts)
		}
		k, _ := readKafkaBytes(mr)
		v, _ := readKafkaBytes(mr)
		recs = append(recs, Record{TimestampMS: ts, Key: k, Value: v})
	}
	return recs
}

func encodeKafkaMessageSet(recs []Record) []byte {
	var out bytes.Buffer
	for _, rec := range recs {
		var body bytes.Buffer
		body.WriteByte(0) // magic v0
		body.WriteByte(0) // attributes
		writeKafkaBytes(&body, rec.Key)
		writeKafkaBytes(&body, rec.Value)
		b := body.Bytes()
		sum := crc32.ChecksumIEEE(b)
		_ = binary.Write(&out, binary.BigEndian, int64(rec.Offset))
		_ = binary.Write(&out, binary.BigEndian, int32(4+len(b)))
		_ = binary.Write(&out, binary.BigEndian, sum)
		out.Write(b)
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleProduce(ctx context.Context, r *bytes.Reader) []byte {
	var acks int16
	var timeoutMS int32
	var topicCount int32
	_ = binary.Read(r, binary.BigEndian, &acks)
	_ = binary.Read(r, binary.BigEndian, &timeoutMS)
	_ = binary.Read(r, binary.BigEndian, &topicCount)

	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, topicCount)
	for t := int32(0); t < topicCount; t++ {
		topic, _ := readKafkaString(r)
		var partCount int32
		_ = binary.Read(r, binary.BigEndian, &partCount)
		writeKafkaString(&out, topic)
		_ = binary.Write(&out, binary.BigEndian, partCount)
		for i := int32(0); i < partCount; i++ {
			var p int32
			_ = binary.Read(r, binary.BigEndian, &p)
			msgSet, _ := readKafkaBytes(r)
			recs := decodeKafkaMessageSet(msgSet)
			_ = binary.Write(&out, binary.BigEndian, p)
			_, baseOff, err := ks.broker.Produce(ctx, topic, int(p), "", recs)
			if err != nil {
				_ = binary.Write(&out, binary.BigEndian, int16(3)) // UNKNOWN_TOPIC_OR_PARTITION
				_ = binary.Write(&out, binary.BigEndian, int64(-1))
			} else {
				_ = binary.Write(&out, binary.BigEndian, int16(0))
				_ = binary.Write(&out, binary.BigEndian, int64(baseOff))
			}
		}
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleFetch(ctx context.Context, r *bytes.Reader) []byte {
	var replicaID, maxWaitMS, minBytes, topicCount int32
	_ = binary.Read(r, binary.BigEndian, &replicaID)
	_ = binary.Read(r, binary.BigEndian, &maxWaitMS)
	_ = binary.Read(r, binary.BigEndian, &minBytes)
	_ = binary.Read(r, binary.BigEndian, &topicCount)

	wait := time.Duration(maxWaitMS) * time.Millisecond
	if wait > 2*time.Second {
		wait = 2 * time.Second
	}

	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, topicCount)
	for t := int32(0); t < topicCount; t++ {
		topic, _ := readKafkaString(r)
		var partCount int32
		_ = binary.Read(r, binary.BigEndian, &partCount)
		writeKafkaString(&out, topic)
		_ = binary.Write(&out, binary.BigEndian, partCount)
		for i := int32(0); i < partCount; i++ {
			var p int32
			var fetchOff int64
			var maxBytes int32
			_ = binary.Read(r, binary.BigEndian, &p)
			_ = binary.Read(r, binary.BigEndian, &fetchOff)
			_ = binary.Read(r, binary.BigEndian, &maxBytes)
			recs, hwm, err := ks.broker.Consume(ctx, topic, int(p), uint64(fetchOff), 256, wait)
			_ = binary.Write(&out, binary.BigEndian, p)
			if err != nil {
				_ = binary.Write(&out, binary.BigEndian, int16(3))
				_ = binary.Write(&out, binary.BigEndian, int64(0))
				writeKafkaBytes(&out, []byte{})
			} else {
				_ = binary.Write(&out, binary.BigEndian, int16(0))
				_ = binary.Write(&out, binary.BigEndian, int64(hwm))
				writeKafkaBytes(&out, encodeKafkaMessageSet(recs))
			}
		}
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleListOffsets(ctx context.Context, apiVer int16, r *bytes.Reader) []byte {
	var replicaID, topicCount int32
	_ = binary.Read(r, binary.BigEndian, &replicaID)
	_ = binary.Read(r, binary.BigEndian, &topicCount)

	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, topicCount)
	for t := int32(0); t < topicCount; t++ {
		topic, _ := readKafkaString(r)
		var partCount int32
		_ = binary.Read(r, binary.BigEndian, &partCount)
		writeKafkaString(&out, topic)
		_ = binary.Write(&out, binary.BigEndian, partCount)
		for i := int32(0); i < partCount; i++ {
			var p int32
			var ts int64
			_ = binary.Read(r, binary.BigEndian, &p)
			_ = binary.Read(r, binary.BigEndian, &ts)
			if apiVer == 0 {
				var maxNum int32
				_ = binary.Read(r, binary.BigEndian, &maxNum)
			}
			earliest, latest, err := ks.broker.PartitionOffsets(ctx, topic, int(p))
			var off uint64
			if err == nil {
				switch ts {
				case -2:
					off = earliest
				case -1:
					off = latest
				default:
					off, err = ks.broker.OffsetForTime(ctx, topic, int(p), ts)
				}
			}
			_ = binary.Write(&out, binary.BigEndian, p)
			if err != nil {
				_ = binary.Write(&out, binary.BigEndian, int16(3))
				if apiVer == 0 {
					_ = binary.Write(&out, binary.BigEndian, int32(0))
				} else {
					_ = binary.Write(&out, binary.BigEndian, int64(-1))
					_ = binary.Write(&out, binary.BigEndian, int64(-1))
				}
				continue
			}
			_ = binary.Write(&out, binary.BigEndian, int16(0))
			if apiVer == 0 {
				_ = binary.Write(&out, binary.BigEndian, int32(1))
				_ = binary.Write(&out, binary.BigEndian, int64(off))
			} else {
				_ = binary.Write(&out, binary.BigEndian, ts)
				_ = binary.Write(&out, binary.BigEndian, int64(off))
			}
		}
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleOffsetCommit(ctx context.Context, r *bytes.Reader) []byte {
	group, _ := readKafkaString(r)
	var topicCount int32
	_ = binary.Read(r, binary.BigEndian, &topicCount)
	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, topicCount)
	for t := int32(0); t < topicCount; t++ {
		topic, _ := readKafkaString(r)
		var partCount int32
		_ = binary.Read(r, binary.BigEndian, &partCount)
		writeKafkaString(&out, topic)
		_ = binary.Write(&out, binary.BigEndian, partCount)
		for i := int32(0); i < partCount; i++ {
			var p int32
			var off int64
			_ = binary.Read(r, binary.BigEndian, &p)
			_ = binary.Read(r, binary.BigEndian, &off)
			_, _ = readKafkaString(r) // metadata
			err := ks.broker.CommitOffset(ctx, group, topic, int(p), uint64(off))
			_ = binary.Write(&out, binary.BigEndian, p)
			if err != nil {
				_ = binary.Write(&out, binary.BigEndian, int16(-1))
			} else {
				_ = binary.Write(&out, binary.BigEndian, int16(0))
			}
		}
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleOffsetFetch(ctx context.Context, r *bytes.Reader) []byte {
	group, _ := readKafkaString(r)
	st, _ := ks.broker.GroupState(ctx, group)
	var topicCount int32
	_ = binary.Read(r, binary.BigEndian, &topicCount)
	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, topicCount)
	for t := int32(0); t < topicCount; t++ {
		topic, _ := readKafkaString(r)
		var partCount int32
		_ = binary.Read(r, binary.BigEndian, &partCount)
		writeKafkaString(&out, topic)
		_ = binary.Write(&out, binary.BigEndian, partCount)
		for i := int32(0); i < partCount; i++ {
			var p int32
			_ = binary.Read(r, binary.BigEndian, &p)
			_ = binary.Write(&out, binary.BigEndian, p)
			key := fmt.Sprintf("%s:%s", topic, strconv.Itoa(int(p)))
			if v, ok := st.Offsets[key]; ok {
				_ = binary.Write(&out, binary.BigEndian, int64(v))
				writeKafkaString(&out, "")
				_ = binary.Write(&out, binary.BigEndian, int16(0))
			} else {
				_ = binary.Write(&out, binary.BigEndian, int64(-1))
				writeKafkaString(&out, "")
				_ = binary.Write(&out, binary.BigEndian, int16(0))
			}
		}
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleFindCoordinator(r *bytes.Reader) []byte {
	_, _ = readKafkaString(r) // coordinator_key
	var out bytes.Buffer
	_ = binary.Write(&out, binary.BigEndian, int16(0))  // error_code
	_ = binary.Write(&out, binary.BigEndian, int32(1))  // node_id
	writeKafkaString(&out, ks.host)                     // host
	_ = binary.Write(&out, binary.BigEndian, ks.port)   // port
	return out.Bytes()
}

func (ks *KafkaServer) handleJoinGroup(ctx context.Context, r *bytes.Reader) []byte {
	groupID, _ := readKafkaString(r)
	var sessionTimeoutMS int32
	_ = binary.Read(r, binary.BigEndian, &sessionTimeoutMS)
	memberID, _ := readKafkaString(r)
	_, _ = readKafkaString(r) // protocol_type
	var protoCount int32
	_ = binary.Read(r, binary.BigEndian, &protoCount)
	topic := ""
	for i := int32(0); i < protoCount; i++ {
		_, _ = readKafkaString(r) // protocol name
		meta, _ := readKafkaBytes(r)
		if topic == "" && len(meta) > 0 {
			// Kafka ConsumerProtocolSubscription v0: version(2B) + topics_count(4B) + topic_str
			mr := bytes.NewReader(meta)
			var ver int16
			var tc int32
			if binary.Read(mr, binary.BigEndian, &ver) == nil && binary.Read(mr, binary.BigEndian, &tc) == nil && tc > 0 {
				topic, _ = readKafkaString(mr)
			}
		}
	}
	if memberID == "" {
		memberID = fmt.Sprintf("kafka-m-%d", time.Now().UnixNano())
	}
	if topic == "" {
		if topics := ks.broker.ListTopics(); len(topics) > 0 {
			topic = topics[0].Name
		}
	}
	st, err := ks.broker.JoinGroup(ctx, groupID, memberID, topic)
	var out bytes.Buffer
	if err != nil {
		_ = binary.Write(&out, binary.BigEndian, int16(15)) // GROUP_COORDINATOR_NOT_AVAILABLE
		_ = binary.Write(&out, binary.BigEndian, int32(-1))
		writeKafkaString(&out, "")
		writeKafkaString(&out, "")
		writeKafkaString(&out, memberID)
		_ = binary.Write(&out, binary.BigEndian, int32(0))
		return out.Bytes()
	}
	_ = binary.Write(&out, binary.BigEndian, int16(0))
	_ = binary.Write(&out, binary.BigEndian, int32(st.Generation))
	writeKafkaString(&out, "sticky")
	writeKafkaString(&out, memberID) // leader_id
	writeKafkaString(&out, memberID) // member_id
	_ = binary.Write(&out, binary.BigEndian, int32(len(st.Members)))
	for m := range st.Members {
		writeKafkaString(&out, m)
		writeKafkaBytes(&out, []byte{})
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleHeartbeat(ctx context.Context, r *bytes.Reader) []byte {
	groupID, _ := readKafkaString(r)
	var gen int32
	_ = binary.Read(r, binary.BigEndian, &gen)
	memberID, _ := readKafkaString(r)
	_, err := ks.broker.Heartbeat(ctx, groupID, memberID)
	var out bytes.Buffer
	if err != nil {
		_ = binary.Write(&out, binary.BigEndian, int16(25)) // UNKNOWN_MEMBER_ID
	} else {
		_ = binary.Write(&out, binary.BigEndian, int16(0))
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleLeaveGroup(ctx context.Context, r *bytes.Reader) []byte {
	groupID, _ := readKafkaString(r)
	memberID, _ := readKafkaString(r)
	_, err := ks.broker.LeaveGroup(ctx, groupID, memberID)
	var out bytes.Buffer
	if err != nil {
		_ = binary.Write(&out, binary.BigEndian, int16(25))
	} else {
		_ = binary.Write(&out, binary.BigEndian, int16(0))
	}
	return out.Bytes()
}

func (ks *KafkaServer) handleSyncGroup(ctx context.Context, r *bytes.Reader) []byte {
	groupID, _ := readKafkaString(r)
	var gen int32
	_ = binary.Read(r, binary.BigEndian, &gen)
	memberID, _ := readKafkaString(r)
	st, err := ks.broker.GroupState(ctx, groupID)
	var out bytes.Buffer
	if err != nil {
		_ = binary.Write(&out, binary.BigEndian, int16(25))
		writeKafkaBytes(&out, []byte{})
		return out.Bytes()
	}
	// Encode Kafka ConsumerProtocolAssignment v0: version(2B) + topic_count(4B) + topic + part_count(4B) + parts + user_data
	var assign bytes.Buffer
	_ = binary.Write(&assign, binary.BigEndian, int16(0))
	parts := st.Assignments[memberID]
	if st.Topic != "" {
		_ = binary.Write(&assign, binary.BigEndian, int32(1))
		writeKafkaString(&assign, st.Topic)
		_ = binary.Write(&assign, binary.BigEndian, int32(len(parts)))
		for _, p := range parts {
			_ = binary.Write(&assign, binary.BigEndian, int32(p))
		}
	} else {
		_ = binary.Write(&assign, binary.BigEndian, int32(0))
	}
	writeKafkaBytes(&assign, []byte{})

	_ = binary.Write(&out, binary.BigEndian, int16(0))
	writeKafkaBytes(&out, assign.Bytes())
	return out.Bytes()
}
