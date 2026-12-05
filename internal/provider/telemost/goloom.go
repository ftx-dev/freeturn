package telemost

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bogdanfinn/websocket"
	"github.com/google/uuid"
	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// Транспорт поверх goloom SFU Телемоста. Телемост форвардит RTP непрозрачно, то есть
// ведёт себя как best-effort датаграммный канал (семантика UDP) - ровно то, что нужно
// UDP-прокси freeturn. Поэтому Session реализует net.Conn без слоя надёжности.
//
// Несущий кодек - VP8: каждый RTP-пакет это "ключевой кадр" (SFU по нему начинает
// форвард), за заголовком кадра лежит наш фрейм: датаграмма, порезанная на фрагменты.
//
// Встреча - широковещательная шина: видео каждого участника получают все. Поэтому у
// фрейма есть отправитель и получатель: клиент шлёт серверу (dst=0) и берёт только
// адресованное ему, сервер берёт dst=0 и разводит клиентов по src (см. ListenGoloom).

const (
	goloomMaxFragData = 1100 // данных в RTP-пакете: UDP ~1160 Б, в пределах ~1200 Б, как у WebRTC; крупнее встреча отбрасывает
	goloomReasmLimit  = 64   // сколько недособранных датаграмм держим до эвикта
	goloomHdrLen      = 14   // src(4) dst(4) id(2) idx(1) cnt(1) len(2)
	goloomMaxPeers    = 64   // клиентов на один сервер; лишних новых отбрасываем

	// Сигнальный протокол встречи (цифры с веб-клиента и goloom-server): без
	// app-пинга SFU закрывает ws (4008), без телеметрии энкодера перестаёт форвардить
	// видео, а подписка на слоты истекает ~45 с после последнего setSlots.
	goloomPingEvery      = 5 * time.Second
	goloomDeadAfter      = 30 * time.Second // ни одного кадра - ws мёртв, переподключаемся
	goloomTelemetryEvery = 20 * time.Second
	goloomSlotsEvery     = 10 * time.Second
	goloomSlots          = 12 // больше SFU не даёт: ~12 видимых участников на встречу
)

// vp8Keyframe: VP8 payload-дескриптор (S=1,PID=0) + заголовок ключевого кадра 320x240.
var vp8Keyframe = []byte{0x10, 0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x40, 0x01, 0xf0, 0x00}

// vp8Delta - тот же префикс той же длины, но межкадровый кадр (P=1). Живое видео - это
// редкие ключевые кадры и поток межкадровых; поток из одних ключевых SFU прореживал.
var vp8Delta = []byte{0x10, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}

const goloomKeyEvery = time.Second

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
	se := webrtc.SettingEngine{}
	se.SetNet(newProtectedNet())
	return webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(i), webrtc.WithSettingEngine(se)), nil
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

type datagram struct {
	src uint32
	b   []byte
}

type partialDatagram struct {
	frags map[uint8][]byte
	count uint8
	seen  time.Time
}

// goloomDebug: GOLOOM_DEBUG=1 - печатать входящие сообщения сигнализации встречи.
var goloomDebug = os.Getenv("GOLOOM_DEBUG") == "1"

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

	self   uint32        // наш адрес во встрече (случайный, ненулевой)
	server bool          // принимает dst=0 от клиентов вместо адресованного себе
	peer   atomic.Uint32 // клиент: сервер, ответивший первым; остальные серверы встречи - мимо

	in     chan datagram
	closed chan struct{}
	once   sync.Once
	cause  error // почему сессия закрылась (до close(closed))

	leaveUID string        // uid отправленного leave; ack закрывает leaveAck
	leaveAck chan struct{} // под wmu

	wmuRTP  sync.Mutex
	lastKey time.Time   // последний ключевой кадр (под wmuRTP)
	keyNext atomic.Bool // встреча просит ключевой кадр
	wseq    uint16
	wts     uint32
	// flushArmed: таймер пустого кадра взведён (под wmuRTP).
	flushArmed bool
	// resendBudget - жетоны на повторы по ARQ (под wmuRTP), см. arqBudgetPerSend.
	resendBudget float64
	budgetAt     time.Time
	// perf - режим своей отправки, peerPerf - режимы клиентов сервера (под wmuRTP).
	perf     perfParams
	perfMode string
	peerPerf map[uint32]perfParams

	stats GoloomStats
	arq   *arqState

	lastRecv  atomic.Int64 // unix-нс последнего кадра ws (watchdog)
	txPackets atomic.Uint64
	txBytes   atomic.Uint64
	slotKey   atomic.Int64

	rmu   sync.Mutex
	reasm map[uint64]*partialDatagram

	pmu     sync.Mutex
	peers   map[uint32]*peerConn
	accepts chan *peerConn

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
	return joinGoloom(ctx, httpClient, link, name, false)
}

// ListenGoloom входит во встречу сервером: клиенты приходят через Accept, каждый -
// отдельный net.PacketConn (по своему адресу во встрече).
func ListenGoloom(ctx context.Context, httpClient *http.Client, link, name string) (*Session, error) {
	s, err := joinGoloom(ctx, httpClient, link, name, true)
	if err != nil {
		return nil, err
	}
	go s.demux()
	return s, nil
}

func joinGoloom(ctx context.Context, httpClient *http.Client, link, name string, server bool) (*Session, error) {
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
		self: randomPeerID(), server: server,
		in: make(chan datagram, 256), closed: make(chan struct{}),
		reasm:   make(map[uint64]*partialDatagram),
		arq:     newARQ(),
		peers:   make(map[uint32]*peerConn),
		accepts: make(chan *peerConn, 16),
	}
	if err := s.handshake(conn, name); err != nil {
		s.Close()
		return nil, err
	}
	s.lastRecv.Store(time.Now().UnixNano())
	go s.readLoop()
	go s.keepalive()
	go s.arqLoop()
	return s, nil
}

func randomPeerID() uint32 {
	for {
		if id := uuid.New().ID(); id != 0 {
			return id
		}
	}
}

// keepalive ведёт себя как веб-клиент: app-пинг, телеметрия энкодера и продление
// подписки на слоты. Живость - по входящим кадрам: тишина дольше goloomDeadAfter
// значит молча оборванный ws.
func (s *Session) keepalive() {
	ping := time.NewTicker(goloomPingEvery)
	tel := time.NewTicker(goloomTelemetryEvery)
	defer ping.Stop()
	defer tel.Stop()
	burst := []time.Duration{3 * time.Second, 8 * time.Second, 15 * time.Second}
	slots := time.NewTimer(burst[0])
	defer slots.Stop()
	start := time.Now()
	for {
		select {
		case <-s.closed:
			return
		case <-ping.C:
			if since := time.Since(time.Unix(0, s.lastRecv.Load())); since > goloomDeadAfter {
				s.closeWith(fmt.Errorf("goloom: нет кадров %s", since.Truncate(time.Second)))
				return
			}
			s.send(map[string]any{"uid": uuid.NewString(), "ping": map[string]any{}})
		case <-tel.C:
			s.send(map[string]any{"uid": uuid.NewString(), "telemetry": s.telemetry()})
		case <-slots.C:
			s.requestVideoSlots()
			next := goloomSlotsEvery
			for _, d := range burst {
				if el := time.Since(start); el < d {
					next = d - el
					break
				}
			}
			slots.Reset(next)
		}
	}
}

// telemetry - getStats() живого видеопаблишера из реальных счётчиков отправки.
func (s *Session) telemetry() map[string]any {
	ts := float64(time.Now().UnixNano()) / 1e6
	pkts, bytes := s.txPackets.Load(), s.txBytes.Load()
	enc := func(v map[string]any) string { b, _ := json.Marshal(v); return string(b) }
	return map[string]any{
		"publisherRawStatsReport": []string{
			enc(map[string]any{"id": "COV0", "timestamp": ts, "type": "codec", "payloadType": 96, "mimeType": "video/VP8", "clockRate": 90000}),
			enc(map[string]any{"id": "OTV0", "timestamp": ts, "type": "outbound-rtp", "kind": "video", "mediaType": "video",
				"mid": s.vmid, "active": true, "bytesSent": bytes, "packetsSent": pkts, "headerBytesSent": pkts * 12,
				"framesEncoded": pkts, "framesSent": pkts, "keyFramesEncoded": pkts/50 + 1,
				"frameWidth": 1280, "frameHeight": 720, "qualityLimitationReason": "none"}),
			enc(map[string]any{"id": "T01", "timestamp": ts, "type": "transport", "bytesSent": bytes, "dtlsState": "connected"}),
		},
		"subscriberRawStatsReport": []string{}, "roomAgentRawStatsReport": []string{},
		"eventsReport": []string{}, "customStats": []string{},
	}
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
	s.video, err = webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8}, "video", name)
	if err != nil {
		return err
	}
	vtr, err := s.pub.AddTransceiverFromTrack(s.video, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		return err
	}
	// RTCP паблишера надо читать: через это чтение интерцепторы pion отвечают на NACK
	// ретрансмитом. Без него каждый потерянный фрагмент рвёт всю датаграмму.
	go func() {
		buf := make([]byte, 1500)
		for {
			n, _, rerr := vtr.Sender().Read(buf)
			if rerr != nil {
				return
			}
			if pkts, perr := rtcp.Unmarshal(buf[:n]); perr == nil {
				for _, p := range pkts {
					switch p.(type) {
					case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
						s.keyNext.Store(true)
					}
					if nk, ok := p.(*rtcp.TransportLayerNack); ok {
						for _, pr := range nk.Nacks {
							s.stats.nacked.Add(uint64(len(pr.PacketList())))
						}
					}
				}
			}
		}
	}()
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

// requestVideoSlots: видео (= данные) приходит только от участников в слотах. Ключ
// растёт - SFU считает каждый запрос новейшей раскладкой.
func (s *Session) requestVideoSlots() {
	slots := make([]map[string]any, goloomSlots)
	for i := range slots {
		slots[i] = map[string]any{"width": 1920, "height": 1080}
	}
	s.send(map[string]any{"uid": uuid.NewString(), "setSlots": map[string]any{
		"slots": slots, "audioSlotsCount": 0, "key": s.slotKey.Add(1),
		"withSelfView": false, "selfViewVisibility": "ON_LOADING_THEN_SHOW", "gridConfig": map[string]any{},
	}})
}

func (s *Session) readLoop() {
	for {
		_, data, err := s.ws.ReadMessage()
		if err != nil {
			s.closeWith(fmt.Errorf("goloom ws: %w", err))
			return
		}
		s.lastRecv.Store(time.Now().UnixNano())
		if goloomDebug {
			log.Printf("goloom %s <- %.600s", map[bool]string{true: "S", false: "C"}[s.server], data)
		}
		var env map[string]json.RawMessage
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		if uidRaw, ok := env["uid"]; ok {
			if _, isAck := env["ack"]; isAck {
				var uid string
				_ = json.Unmarshal(uidRaw, &uid)
				s.wmu.Lock()
				if s.leaveAck != nil && uid == s.leaveUID {
					close(s.leaveAck)
					s.leaveAck = nil
				}
				s.wmu.Unlock()
			} else {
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
		if raw, ok := env["slotsConfig"]; ok {
			s.stats.slots.Store(summarizeSlots(raw))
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
				s.stats.tracks.Add(1)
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
	s.stats.offers.Add(1)
	// Слоты - только после первого оффера, дальше их продлевает keepalive: setSlots на
	// каждый оффер провоцирует новый оффер, и подписчик бесконечно перестраивается.
	if s.slotKey.Load() == 0 {
		s.requestVideoSlots()
	}
}

// readTrack разбирает входящие RTP-пакеты чужого видео и собирает из них датаграммы.

func (s *Session) readTrack(tr *webrtc.TrackRemote) {
	var last uint16
	first := true
	for {
		pkt, _, err := tr.ReadRTP()
		if err != nil {
			return
		}
		if d := pkt.SequenceNumber - last; !first && d > 1 && d < 0x8000 {
			s.stats.rtpGaps.Add(uint64(d - 1))
		}
		first, last = false, pkt.SequenceNumber
		s.onFragment(pkt.Payload)
	}
}

// onFragment: payload = vp8Keyframe-префикс + [src(4) dst(4) id(2) idx(1) cnt(1) len(2)] + данные.
func (s *Session) onFragment(payload []byte) {
	s.stats.rtp.Add(1)
	if len(payload) < len(vp8Keyframe)+goloomHdrLen {
		s.stats.junk.Add(1)
		return
	}
	h := payload[len(vp8Keyframe):]
	src := binary.BigEndian.Uint32(h[0:4])
	dst := binary.BigEndian.Uint32(h[4:8])
	id := binary.BigEndian.Uint16(h[8:10])
	idx := h[10]
	cnt := h[11]
	dlen := int(binary.BigEndian.Uint16(h[12:14]))
	body := h[goloomHdrLen:]
	if cnt == 0 && dlen == 0 && src != 0 {
		return // пустой кадр-выталкиватель (flush)
	}
	if (cnt != 0 && idx >= cnt) || dlen > len(body) || src == 0 {
		s.stats.junk.Add(1)
		return
	}
	// Сервер слушает клиентов (dst=0), клиент - только адресованное ему и только от
	// одного сервера: второй сервер в той же встрече иначе смешал бы рукопожатия.
	if s.server {
		if dst != 0 {
			return
		}
	} else {
		if dst != s.self {
			s.stats.notMine.Add(1)
			return
		}
		if !s.peer.CompareAndSwap(0, src) && s.peer.Load() != src {
			s.stats.otherServer.Add(1)
			return
		}
	}
	if cnt == 0 { // служебный кадр: режим клиента или запрос повтора (список номеров)
		if idx == goloomPerfIdx {
			s.onPerf(src, body[:dlen])
		} else {
			s.onNack(src, body[:dlen])
		}
		return
	}
	s.stats.accepted.Add(1)
	frag := make([]byte, dlen)
	copy(frag, body[:dlen])

	if cnt == 1 {
		s.deliverOnce(src, id, frag)
		return
	}
	if s.arq.has(src, id) { // копия или повтор уже собранной датаграммы
		s.stats.dups.Add(1)
		return
	}
	key := uint64(src)<<16 | uint64(id)
	s.rmu.Lock()
	p := s.reasm[key]
	if p == nil {
		if len(s.reasm) >= goloomReasmLimit {
			s.evictOldest()
		}
		p = &partialDatagram{frags: make(map[uint8][]byte, cnt)}
		s.reasm[key] = p
	}
	p.count = cnt
	p.seen = time.Now()
	p.frags[idx] = frag
	complete := len(p.frags) == int(cnt)
	if complete {
		delete(s.reasm, key)
	}
	s.rmu.Unlock()

	if complete {
		out := make([]byte, 0, int(cnt)*goloomMaxFragData)
		for i := uint8(0); i < cnt; i++ {
			out = append(out, p.frags[i]...)
		}
		s.deliverOnce(src, id, out)
	}
}

// deliverOnce отдаёт датаграмму, если она не дубликат уже принятой (повтор по ARQ).
func (s *Session) deliverOnce(src uint32, id uint16, b []byte) {
	if !s.arq.accept(src, id, time.Now()) {
		s.stats.dups.Add(1)
		return
	}
	s.deliver(datagram{src, b})
}

func (s *Session) evictOldest() {
	var oldID uint64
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

func (s *Session) deliver(dg datagram) {
	select {
	case s.in <- dg:
	case <-s.closed:
	default: // переполнение - роняем датаграмму (семантика UDP)
		s.stats.overflow.Add(1)
	}
}

// Write шлёт одну датаграмму серверу встречи (клиентская сторона).
func (s *Session) Write(b []byte) (int, error) { return s.writeTo(b, 0) }

// writeTo шлёт одну датаграмму участнику dst, при необходимости нарезая на RTP-пакеты.
func (s *Session) writeTo(b []byte, dst uint32) (int, error) {
	select {
	case <-s.closed:
		return 0, net.ErrClosed
	default:
	}
	if s.video == nil {
		return 0, errors.New("goloom: publisher not ready")
	}
	s.wmuRTP.Lock()
	defer s.wmuRTP.Unlock()
	id := s.arq.nextID(dst)
	cnt := (len(b) + goloomMaxFragData - 1) / goloomMaxFragData
	if cnt == 0 {
		cnt = 1 // пустую датаграмму тоже передаём
	}
	perf := s.perfTo(dst)
	pls := make([][]byte, 0, cnt)
	for i := 0; i < cnt; i++ {
		start := i * goloomMaxFragData
		end := min(start+goloomMaxFragData, len(b))
		pls = append(pls, s.frame(dst, id, uint8(i), uint8(cnt), b[start:end]))
	}
	copies := 1
	if len(b) <= perfCopyMax {
		copies = perf.copies
	}
	for c := 0; c < copies; c++ {
		for _, pl := range pls {
			if err := s.writeRTPLocked(pl); err != nil {
				return 0, err
			}
		}
	}
	s.arq.remember(dst, id, pls)
	s.resendBudget = min(s.resendBudget+perf.budgetPerSend, perf.budgetMax)
	if !s.flushArmed {
		s.flushArmed = true
		time.AfterFunc(goloomFlushAfter, s.flush)
	}
	return len(b), nil
}

// goloomFlushAfter: SFU встречи отдаёт кадр, только когда пришёл следующий. Редкая
// датаграмма (рукопожатие WireGuard раз в 5 с) иначе висит до следующей и приходит
// устаревшей - поэтому вслед за данными шлём пустой кадр.
const goloomFlushAfter = 10 * time.Millisecond

// flush выталкивает последний кадр из SFU пустым кадром (cnt=0, получатель его пропускает).
func (s *Session) flush() {
	s.wmuRTP.Lock()
	defer s.wmuRTP.Unlock()
	s.flushArmed = false
	select {
	case <-s.closed:
		return
	default:
	}
	_ = s.writeRTPLocked(s.frame(0, 0, 0, 0, nil))
}

// frame - RTP-нагрузка: vp8Keyframe-префикс + [src dst id idx cnt len] + данные.
func (s *Session) frame(dst uint32, id uint16, idx, cnt uint8, data []byte) []byte {
	pl := make([]byte, 0, len(vp8Keyframe)+goloomHdrLen+len(data))
	pl = append(pl, vp8Keyframe...)
	var hdr [goloomHdrLen]byte
	binary.BigEndian.PutUint32(hdr[0:4], s.self)
	binary.BigEndian.PutUint32(hdr[4:8], dst)
	binary.BigEndian.PutUint16(hdr[8:10], id)
	hdr[10], hdr[11] = idx, cnt
	binary.BigEndian.PutUint16(hdr[12:14], uint16(len(data)))
	pl = append(pl, hdr[:]...)
	return append(pl, data...)
}

func (s *Session) writeRTPLocked(pl []byte) error {
	// Ключевой кадр - раз в секунду и по запросу встречи (PLI/FIR), остальные межкадровые.
	if now := time.Now(); s.keyNext.Swap(false) || now.Sub(s.lastKey) >= goloomKeyEvery {
		s.lastKey = now
		copy(pl, vp8Keyframe)
	} else {
		copy(pl, vp8Delta)
	}
	s.txPackets.Add(1)
	s.txBytes.Add(uint64(len(pl) + 12))
	s.wseq++
	s.wts += 3000
	return s.video.WriteRTP(&rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: s.wseq, Timestamp: s.wts, Marker: true},
		Payload: pl,
	})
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
		return copy(b, dg.b), nil
	case <-timeout:
		return 0, goloomTimeout{}
	case <-s.closed:
		return 0, net.ErrClosed
	}
}

func (s *Session) Close() error { return s.closeWith(net.ErrClosed) }

func (s *Session) closeWith(cause error) error {
	s.once.Do(func() {
		s.cause = cause
		// leave до закрытия ws и с ожиданием ack: без него SFU держит нас призраком
		// ~8-9 минут, и слот подписчика может привязаться к призраку - тот, кто
		// подключится следом, не увидит ничьих данных.
		s.sendLeave(1500 * time.Millisecond)
		close(s.closed)
		if s.sub != nil {
			_ = s.sub.Close()
		}
		if s.pub != nil {
			_ = s.pub.Close()
		}
		s.wmu.Lock()
		_ = s.ws.SetWriteDeadline(time.Now().Add(time.Second))
		_ = s.ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
		s.wmu.Unlock()
		_ = s.ws.Close()
	})
	return nil
}

// sendLeave шлёт leave и ждёт его ack не дольше timeout (ws уже мёртв - не ждём).
func (s *Session) sendLeave(timeout time.Duration) {
	ack := make(chan struct{})
	uid := uuid.NewString()
	s.wmu.Lock()
	s.leaveUID, s.leaveAck = uid, ack
	_ = s.ws.SetWriteDeadline(time.Now().Add(time.Second))
	err := s.ws.WriteJSON(map[string]any{"uid": uid, "leave": map[string]any{}})
	s.wmu.Unlock()
	if err != nil {
		return
	}
	select {
	case <-ack:
	case <-time.After(timeout):
	}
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

// GoloomStats - счётчики приёма: где теряются данные, пришедшие из встречи.
type GoloomStats struct {
	rtp, junk, notMine, otherServer, accepted, overflow, tracks, offers atomic.Uint64
	nacked, rtpGaps, nackSent, resent, resendSkipped, dups              atomic.Uint64
	slots                                                               atomic.Value // string: сводка последнего slotsConfig
}

// summarizeSlots: сколько слотов видео нам выдала встреча и сколько из них реально
// доставляются (limitationReason NO_LIMITATION); иначе - причины ограничения.
func summarizeSlots(raw json.RawMessage) string {
	var sc struct {
		Slots []struct {
			Video *struct {
				Mid    string `json:"mid"`
				Reason string `json:"limitationReason"`
			} `json:"participantVideoByMid"`
			Participant *struct{} `json:"participant"`
		} `json:"slots"`
	}
	if json.Unmarshal(raw, &sc) != nil {
		return "?"
	}
	bound, waiting := 0, 0
	limited := map[string]int{}
	for _, sl := range sc.Slots {
		switch {
		case sl.Video != nil && sl.Video.Reason == "NO_LIMITATION" && sl.Video.Mid != "":
			bound++
		case sl.Video != nil:
			limited[sl.Video.Reason]++
		case sl.Participant != nil:
			waiting++
		}
	}
	out := fmt.Sprintf("видео %d, без видео %d", bound, waiting)
	for r, n := range limited {
		out += fmt.Sprintf(", %s %d", r, n)
	}
	return out
}

// Stats - сводка приёма одной строкой для логов.
func (s *Session) Stats() string {
	st := &s.stats
	slots, _ := st.slots.Load().(string)
	if slots == "" {
		slots = "нет данных"
	}
	pcState := func(pc *webrtc.PeerConnection) string {
		if pc == nil {
			return "нет"
		}
		return pc.ConnectionState().String()
	}
	return fmt.Sprintf("pub %s, sub %s; rtp %d (наши %d, чужим %d, другой сервер %d, мусор %d, переполнение %d, пропуски номеров %d), NACK от встречи %d, повторы: запрошено %d, переслано %d, сверх бюджета %d, дублей %d, треков %d, офферов %d, слоты: %s",
		pcState(s.pub), pcState(s.sub), st.rtp.Load(), st.accepted.Load(), st.notMine.Load(), st.otherServer.Load(), st.junk.Load(),
		st.overflow.Load(), st.rtpGaps.Load(), st.nacked.Load(), st.nackSent.Load(), st.resent.Load(), st.resendSkipped.Load(), st.dups.Load(), st.tracks.Load(), st.offers.Load(), slots)
}

// Cause - почему сессия закрылась (nil, пока жива).
func (s *Session) Cause() error {
	select {
	case <-s.closed:
		return s.cause
	default:
		return nil
	}
}
