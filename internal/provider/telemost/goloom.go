package telemost

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"sync"
	"time"

	"github.com/bogdanfinn/websocket"
	"github.com/google/uuid"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// Транспорт поверх goloom SFU Телемоста. Телемост форвардит RTP непрозрачно, то есть
// ведёт себя как best-effort датаграммный канал (семантика UDP) - ровно то, что нужно
// UDP-прокси freeturn. Поэтому Session реализует net.Conn без слоя надёжности.
//
// Несущий кодек - VP8: каждый RTP-пакет это "ключевой кадр" (SFU по нему начинает
// форвард), за заголовком кадра лежит наш фрейм: датаграмма, порезанная на фрагменты.

const (
	goloomMaxFragData = 1000 // байт наших данных в одном RTP-пакете
	goloomReasmLimit  = 64   // сколько недособранных датаграмм держим до эвикта
)

// vp8Keyframe: VP8 payload-дескриптор (S=1,PID=0) + заголовок ключевого кадра 320x240.
var vp8Keyframe = []byte{0x10, 0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x40, 0x01, 0xf0, 0x00}

// goloomCaps - capabilitiesOffer как у веб-клиента Телемоста; с усечённым набором SFU
// рвёт сессию. dataChannelSharing/VP8 оставляем - это несущий кодек данных.
const goloomCaps = `{"offerAnswerMode":["SEPARATE"],"initialSubscriberOffer":["ON_HELLO"],"slotsMode":["FROM_CONTROLLER"],"simulcastMode":["DISABLED","STATIC"],"selfVadStatus":["FROM_SERVER","FROM_CLIENT"],"dataChannelSharing":["TO_RTP"],"videoEncoderConfig":["NO_CONFIG","ONLY_INIT_CONFIG","RUNTIME_CONFIG"],"dataChannelVideoCodec":["VP8","UNIQUE_CODEC_FROM_TRACK_DESCRIPTION"],"bandwidthLimitationReason":["BANDWIDTH_REASON_DISABLED","BANDWIDTH_REASON_ENABLED"],"sdkDefaultDeviceManagement":["SDK_DEFAULT_DEVICE_MANAGEMENT_DISABLED","SDK_DEFAULT_DEVICE_MANAGEMENT_ENABLED"],"joinOrderLayout":["JOIN_ORDER_LAYOUT_DISABLED","JOIN_ORDER_LAYOUT_ENABLED"],"pinLayout":["PIN_LAYOUT_DISABLED"],"sendSelfViewVideoSlot":["SEND_SELF_VIEW_VIDEO_SLOT_DISABLED","SEND_SELF_VIEW_VIDEO_SLOT_ENABLED"],"serverLayoutTransition":["SERVER_LAYOUT_TRANSITION_DISABLED"],"sdkPublisherOptimizeBitrate":["SDK_PUBLISHER_OPTIMIZE_BITRATE_DISABLED","SDK_PUBLISHER_OPTIMIZE_BITRATE_FULL","SDK_PUBLISHER_OPTIMIZE_BITRATE_ONLY_SELF"],"sdkNetworkLostDetection":["SDK_NETWORK_LOST_DETECTION_DISABLED"],"sdkNetworkPathMonitor":["SDK_NETWORK_PATH_MONITOR_DISABLED"],"publisherVp9":["PUBLISH_VP9_DISABLED","PUBLISH_VP9_ENABLED"],"svcMode":["SVC_MODE_DISABLED","SVC_MODE_L3T3","SVC_MODE_L3T3_KEY"],"subscriberOfferAsyncAck":["SUBSCRIBER_OFFER_ASYNC_ACK_DISABLED","SUBSCRIBER_OFFER_ASYNC_ACK_ENABLED"],"androidBluetoothRoutingFix":["ANDROID_BLUETOOTH_ROUTING_FIX_DISABLED"],"fixedIceCandidatesPoolSize":["FIXED_ICE_CANDIDATES_POOL_SIZE_DISABLED"],"sdkAndroidTelecomIntegration":["SDK_ANDROID_TELECOM_INTEGRATION_DISABLED"],"setActiveCodecsMode":["SET_ACTIVE_CODECS_MODE_DISABLED","SET_ACTIVE_CODECS_MODE_VIDEO_ONLY"],"subscriberDtlsPassiveMode":["SUBSCRIBER_DTLS_PASSIVE_MODE_DISABLED","SUBSCRIBER_DTLS_PASSIVE_MODE_ENABLED"],"publisherOpusDred":["PUBLISHER_OPUS_DRED_DISABLED"],"publisherOpusLowBitrate":["PUBLISHER_OPUS_LOW_BITRATE_DISABLED"],"sdkAndroidDestroySessionOnTaskRemoved":["SDK_ANDROID_DESTROY_SESSION_ON_TASK_REMOVED_DISABLED"],"publisherOpusDredAndroid":["PUBLISHER_OPUS_DRED_ANDROID_DISABLED"],"publisherOpusDredIos":["PUBLISHER_OPUS_DRED_IOS_DISABLED"],"subscriberOpusDredAndroid":["SUBSCRIBER_OPUS_DRED_ANDROID_DISABLED"],"subscriberOpusDredIos":["SUBSCRIBER_OPUS_DRED_IOS_DISABLED"],"svcModes":["FALSE"],"reportTelemetryModes":["TRUE"],"keepDefaultDevicesModes":["FALSE"]}`

// newGoloomAPI - pion API ровно с кодеками веб-клиента Телемоста: opus(111), VP8(96),
// VP9(98). Полный набор pion (H264/AV1/RTX/red) SFU отвергает как "Handshake failed".
func newGoloomAPI() (*webrtc.API, error) {
	m := &webrtc.MediaEngine{}
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
			SDPFmtpLine:  "minptime=10;useinbandfec=1",
			RTCPFeedback: []webrtc.RTCPFeedback{{Type: "transport-cc"}, {Type: "nack"}},
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, err
	}
	vfb := []webrtc.RTCPFeedback{{Type: "goog-remb"}, {Type: "transport-cc"}, {Type: "ccm", Parameter: "fir"}, {Type: "nack"}, {Type: "nack", Parameter: "pli"}}
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000, RTCPFeedback: vfb},
		PayloadType:        96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000, SDPFmtpLine: "profile-id=0", RTCPFeedback: vfb},
		PayloadType:        98,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	i := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(m, i); err != nil {
		return nil, err
	}
	return webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(i)), nil
}

func goloomICEMsg(cand *webrtc.ICECandidate, target string) map[string]any {
	ci := cand.ToJSON()
	mid := "0"
	if ci.SDPMid != nil {
		mid = *ci.SDPMid
	}
	var idx uint16
	if ci.SDPMLineIndex != nil {
		idx = *ci.SDPMLineIndex
	}
	return map[string]any{"uid": uuid.NewString(), "webrtcIceCandidate": map[string]any{
		"candidate": ci.Candidate, "sdpMid": mid, "sdpMlineIndex": idx, "target": target, "pcSeq": 1,
	}}
}

type goloomTimeout struct{}

func (goloomTimeout) Error() string   { return "goloom: i/o timeout" }
func (goloomTimeout) Timeout() bool   { return true }
func (goloomTimeout) Temporary() bool { return true }

type goloomAddr struct{ room string }

func (a goloomAddr) Network() string { return "goloom" }
func (a goloomAddr) String() string  { return a.room }

type partialDatagram struct {
	frags map[uint8][]byte
	count uint8
	seen  time.Time
}

// Session - датаграммный net.Conn поверх одной встречи Телемоста.
type Session struct {
	ws    *websocket.Conn
	wmu   sync.Mutex
	api   *webrtc.API
	ice   []webrtc.ICEServer
	pub   *webrtc.PeerConnection
	sub   *webrtc.PeerConnection
	video *webrtc.TrackLocalStaticRTP
	vmid  string
	room  string

	in     chan []byte
	closed chan struct{}
	once   sync.Once

	wseq uint16
	wts  uint32
	wid  uint16

	rmu   sync.Mutex
	reasm map[uint16]*partialDatagram

	dmu      sync.Mutex
	readDead time.Time
}

// readGoloomServerHello читает кадры до serverHello и возвращает ICE-серверы и uid кадра.
func readGoloomServerHello(ws *websocket.Conn) ([]webrtc.ICEServer, string, error) {
	for i := 0; i < 16; i++ {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return nil, "", fmt.Errorf("telemost join: read serverHello: %w", err)
		}
		var m serverHelloMsg
		if json.Unmarshal(data, &m) != nil || len(m.ServerHello.RTCConfiguration.IceServers) == 0 {
			continue
		}
		var env struct {
			UID string `json:"uid"`
		}
		_ = json.Unmarshal(data, &env)
		out := make([]webrtc.ICEServer, 0, len(m.ServerHello.RTCConfiguration.IceServers))
		for _, sv := range m.ServerHello.RTCConfiguration.IceServers {
			srv := webrtc.ICEServer{URLs: sv.URLs}
			if sv.Username != "" {
				srv.Username = sv.Username
				srv.Credential = sv.Credential
			}
			out = append(out, srv)
		}
		return out, env.UID, nil
	}
	return nil, "", fmt.Errorf("telemost join: serverHello not received")
}

// JoinGoloom входит во встречу Телемоста участником и возвращает датаграммный канал.
// link - ссылка вида https://telemost.yandex.ru/j/<code>; name - отображаемое имя.
func JoinGoloom(ctx context.Context, httpClient *http.Client, link, name string) (*Session, error) {
	code := joinCode(link)
	if code == "" {
		return nil, ErrInvalidJoinLink
	}
	if httpClient == nil {
		jar, _ := cookiejar.New(nil)
		httpClient = &http.Client{Jar: jar, Timeout: joinTimeout}
	}
	seedCookies(ctx, httpClient, code)
	conn, err := fetchConnection(ctx, httpClient, code, name)
	if err != nil {
		return nil, err
	}
	ws, err := dialGoloom(ctx, httpClient, conn.ClientCfg.MediaServerURL)
	if err != nil {
		return nil, err
	}
	api, err := newGoloomAPI()
	if err != nil {
		_ = ws.Close()
		return nil, err
	}
	s := &Session{
		ws: ws, api: api, room: conn.RoomID,
		in: make(chan []byte, 256), closed: make(chan struct{}),
		reasm: make(map[uint16]*partialDatagram),
	}
	if err := s.handshake(conn, name); err != nil {
		_ = ws.Close()
		return nil, err
	}
	go s.readLoop()
	return s, nil
}

func (s *Session) send(v any) {
	s.wmu.Lock()
	_ = s.ws.WriteJSON(v)
	s.wmu.Unlock()
}

func (s *Session) ack(uid string) {
	s.send(map[string]any{"uid": uid, "ack": map[string]any{"status": map[string]any{"code": "OK"}}})
}

// handshake повторяет проверенную последовательность входа участником.
func (s *Session) handshake(conn connectionResponse, name string) error {
	var caps map[string]any
	_ = json.Unmarshal([]byte(goloomCaps), &caps)
	s.send(map[string]any{"uid": uuid.NewString(), "hello": map[string]any{
		"participantMeta":        map[string]any{"name": name, "role": "SPEAKER", "description": "", "sendAudio": false, "sendVideo": true},
		"participantAttributes":  map[string]any{"name": name, "role": "SPEAKER", "description": ""},
		"sendAudio":              false,
		"sendVideo":              true,
		"sendSharing":            false,
		"participantId":          conn.PeerID,
		"roomId":                 conn.RoomID,
		"serviceName":            "telemost",
		"credentials":            conn.Credentials,
		"disablePublisher":       false,
		"disableSubscriber":      false,
		"disableSubscriberAudio": true,
		"capabilitiesOffer":      caps,
		"sdkInitializationId":    uuid.NewString(),
		"sdkInfo":                map[string]any{"implementation": "browser", "version": "6.8.0", "userAgent": userAgent, "hwConcurrency": 8},
	}})

	ice, shUID, err := readGoloomServerHello(s.ws)
	if err != nil {
		return err
	}
	s.ice = ice
	if shUID != "" {
		s.ack(shUID) // без ack serverHello SFU рвёт сессию "Handshake failed"
	}

	s.pub, err = s.api.NewPeerConnection(webrtc.Configuration{ICEServers: ice})
	if err != nil {
		return err
	}
	s.video, err = webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8}, "video", "freeturn")
	if err != nil {
		return err
	}
	vtr, err := s.pub.AddTransceiverFromTrack(s.video, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		return err
	}
	s.pub.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c != nil {
			s.send(goloomICEMsg(c, "PUBLISHER"))
		}
	})
	offer, err := s.pub.CreateOffer(nil)
	if err != nil {
		return err
	}
	if err := s.pub.SetLocalDescription(offer); err != nil {
		return err
	}
	s.vmid = vtr.Mid()
	// a=cryptex есть у pion, нет у браузера; SFU его не ждёт. Локальное описание не трогаем.
	sent := strings.ReplaceAll(s.pub.LocalDescription().SDP, "a=cryptex\r\n", "")
	s.send(map[string]any{"uid": uuid.NewString(), "publisherSdpOffer": map[string]any{"pcSeq": 1, "sdp": sent, "tracks": []any{}}})
	return nil
}

func (s *Session) declareVideoTrack() {
	// Формат из SDK buildTracksInfo; без него SFU не биндит видео в слот и не форвардит.
	s.send(map[string]any{"uid": uuid.NewString(), "updatePublisherTrackDescription": map[string]any{
		"publisherTrackDescriptions": []any{map[string]any{
			"mid": s.vmid, "transceiverMid": s.vmid, "kind": "VIDEO",
			"priority": 0, "label": "video", "codecs": map[string]any{}, "groupId": 1, "description": "",
		}},
	}})
}

func (s *Session) requestVideoSlots() {
	slots := make([]map[string]any, 12)
	for i := range slots {
		if i < 4 {
			slots[i] = map[string]any{"width": 640, "height": 480}
		} else {
			slots[i] = map[string]any{"width": 0, "height": 0}
		}
	}
	s.send(map[string]any{"uid": uuid.NewString(), "setSlots": map[string]any{
		"slots": slots, "audioSlotsCount": 0, "key": 1,
		"withSelfView": false, "selfViewVisibility": "ALWAYS_HIDE", "gridConfig": map[string]any{},
	}})
}

func (s *Session) readLoop() {
	defer s.Close()
	for {
		_, data, err := s.ws.ReadMessage()
		if err != nil {
			return
		}
		var env map[string]json.RawMessage
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		if uidRaw, ok := env["uid"]; ok {
			if _, isAck := env["ack"]; !isAck {
				var uid string
				_ = json.Unmarshal(uidRaw, &uid)
				s.ack(uid)
			}
		}
		if raw, ok := env["publisherSdpAnswer"]; ok {
			var a struct {
				SDP string `json:"sdp"`
			}
			_ = json.Unmarshal(raw, &a)
			if s.pub.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: a.SDP}) == nil {
				s.declareVideoTrack()
			}
		}
		if raw, ok := env["subscriberSdpOffer"]; ok {
			s.handleSubscriberOffer(raw)
		}
		if raw, ok := env["webrtcIceCandidate"]; ok {
			var cc struct {
				Candidate string `json:"candidate"`
				Target    string `json:"target"`
			}
			_ = json.Unmarshal(raw, &cc)
			if cc.Candidate == "" {
				continue
			}
			init := webrtc.ICECandidateInit{Candidate: cc.Candidate}
			if cc.Target == "SUBSCRIBER" && s.sub != nil {
				_ = s.sub.AddICECandidate(init)
			} else if s.pub != nil {
				_ = s.pub.AddICECandidate(init)
			}
		}
	}
}

func (s *Session) handleSubscriberOffer(raw json.RawMessage) {
	var o struct {
		SDP   string `json:"sdp"`
		PcSeq int    `json:"pcSeq"`
	}
	_ = json.Unmarshal(raw, &o)
	if s.sub == nil {
		sub, err := s.api.NewPeerConnection(webrtc.Configuration{ICEServers: s.ice})
		if err != nil {
			return
		}
		s.sub = sub
		sub.OnICECandidate(func(c *webrtc.ICECandidate) {
			if c != nil {
				s.send(goloomICEMsg(c, "SUBSCRIBER"))
			}
		})
		sub.OnTrack(func(tr *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
			if tr.Kind() == webrtc.RTPCodecTypeVideo {
				s.readTrack(tr)
			}
		})
	}
	if s.sub.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: o.SDP}) != nil {
		return
	}
	ans, err := s.sub.CreateAnswer(nil)
	if err != nil {
		return
	}
	_ = s.sub.SetLocalDescription(ans)
	s.send(map[string]any{"uid": uuid.NewString(), "subscriberSdpAnswer": map[string]any{"sdp": ans.SDP, "pcSeq": o.PcSeq}})
	s.requestVideoSlots()
}

// readTrack разбирает входящие RTP-пакеты чужого видео и собирает из них датаграммы.
func (s *Session) readTrack(tr *webrtc.TrackRemote) {
	for {
		pkt, _, err := tr.ReadRTP()
		if err != nil {
			return
		}
		s.onFragment(pkt.Payload)
	}
}

// onFragment: payload = vp8Keyframe-префикс + [id(2) idx(1) cnt(1) len(2)] + данные.
func (s *Session) onFragment(payload []byte) {
	if len(payload) < len(vp8Keyframe)+6 {
		return
	}
	h := payload[len(vp8Keyframe):]
	id := binary.BigEndian.Uint16(h[0:2])
	idx := h[2]
	cnt := h[3]
	dlen := int(binary.BigEndian.Uint16(h[4:6]))
	body := h[6:]
	if cnt == 0 || idx >= cnt || dlen > len(body) {
		return
	}
	frag := make([]byte, dlen)
	copy(frag, body[:dlen])

	if cnt == 1 {
		s.deliver(frag)
		return
	}
	s.rmu.Lock()
	p := s.reasm[id]
	if p == nil {
		if len(s.reasm) >= goloomReasmLimit {
			s.evictOldest()
		}
		p = &partialDatagram{frags: make(map[uint8][]byte, cnt)}
		s.reasm[id] = p
	}
	p.count = cnt
	p.seen = time.Now()
	p.frags[idx] = frag
	complete := len(p.frags) == int(cnt)
	if complete {
		delete(s.reasm, id)
	}
	s.rmu.Unlock()

	if complete {
		out := make([]byte, 0, int(cnt)*goloomMaxFragData)
		for i := uint8(0); i < cnt; i++ {
			out = append(out, p.frags[i]...)
		}
		s.deliver(out)
	}
}

func (s *Session) evictOldest() {
	var oldID uint16
	oldest := time.Now()
	first := true
	for id, p := range s.reasm {
		if first || p.seen.Before(oldest) {
			oldID, oldest, first = id, p.seen, false
		}
	}
	if !first {
		delete(s.reasm, oldID)
	}
}

func (s *Session) deliver(dg []byte) {
	select {
	case s.in <- dg:
	case <-s.closed:
	default: // переполнение - роняем датаграмму (семантика UDP)
	}
}

// Write шлёт одну датаграмму, при необходимости нарезая на RTP-пакеты.
func (s *Session) Write(b []byte) (int, error) {
	select {
	case <-s.closed:
		return 0, net.ErrClosed
	default:
	}
	if s.video == nil {
		return 0, errors.New("goloom: publisher not ready")
	}
	s.wid++
	id := s.wid
	cnt := (len(b) + goloomMaxFragData - 1) / goloomMaxFragData
	if cnt == 0 {
		cnt = 1 // пустую датаграмму тоже передаём
	}
	for i := 0; i < cnt; i++ {
		start := i * goloomMaxFragData
		end := start + goloomMaxFragData
		if end > len(b) {
			end = len(b)
		}
		frag := b[start:end]
		pl := make([]byte, 0, len(vp8Keyframe)+6+len(frag))
		pl = append(pl, vp8Keyframe...)
		var hdr [6]byte
		binary.BigEndian.PutUint16(hdr[0:2], id)
		hdr[2] = uint8(i)
		hdr[3] = uint8(cnt)
		binary.BigEndian.PutUint16(hdr[4:6], uint16(len(frag)))
		pl = append(pl, hdr[:]...)
		pl = append(pl, frag...)

		s.wseq++
		s.wts += 3000
		if err := s.video.WriteRTP(&rtp.Packet{
			Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: s.wseq, Timestamp: s.wts, Marker: true},
			Payload: pl,
		}); err != nil {
			return 0, err
		}
	}
	return len(b), nil
}

// Read возвращает одну датаграмму (семантика пакета: лишнее в неё не влезшее отбрасывается).
func (s *Session) Read(b []byte) (int, error) {
	s.dmu.Lock()
	dl := s.readDead
	s.dmu.Unlock()
	var timeout <-chan time.Time
	if !dl.IsZero() {
		t := time.NewTimer(time.Until(dl))
		defer t.Stop()
		timeout = t.C
	}
	select {
	case dg := <-s.in:
		return copy(b, dg), nil
	case <-timeout:
		return 0, goloomTimeout{}
	case <-s.closed:
		return 0, net.ErrClosed
	}
}

func (s *Session) Close() error {
	s.once.Do(func() {
		close(s.closed)
		if s.sub != nil {
			_ = s.sub.Close()
		}
		if s.pub != nil {
			_ = s.pub.Close()
		}
		_ = s.ws.Close()
	})
	return nil
}

func (s *Session) LocalAddr() net.Addr  { return goloomAddr{s.room} }
func (s *Session) RemoteAddr() net.Addr { return goloomAddr{s.room} }

// ReadFrom/WriteTo: Session - ещё и net.PacketConn, чтобы pion/dtls работал поверх него
// как поверх UDP. Канал точка-точка: адрес всегда один (встреча).
func (s *Session) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := s.Read(p)
	return n, goloomAddr{s.room}, err
}

func (s *Session) WriteTo(p []byte, _ net.Addr) (int, error) {
	return s.Write(p)
}

var _ net.PacketConn = (*Session)(nil)

func (s *Session) SetDeadline(t time.Time) error {
	return s.SetReadDeadline(t)
}

func (s *Session) SetReadDeadline(t time.Time) error {
	s.dmu.Lock()
	s.readDead = t
	s.dmu.Unlock()
	return nil
}

func (s *Session) SetWriteDeadline(time.Time) error { return nil }

var _ net.Conn = (*Session)(nil)
