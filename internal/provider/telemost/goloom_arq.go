package telemost

import (
	"encoding/binary"
	"sync"
	"time"
)

// Перезапрос потерянных датаграмм. SFU встречи теряет ~30% кадров и сам их не
// перепосылает (NACK от него почти не приходят), а TCP внутри туннеля при такой
// потере рвётся. Отправитель нумерует датаграммы отдельно для каждого получателя и
// хранит последние arqRing; получатель по пропускам номеров просит повтор.
const (
	arqRing    = 512                   // сколько отправленных датаграмм хранить на получателя
	arqTries   = 3                     // сколько раз просить одну датаграмму
	arqRetry   = 40 * time.Millisecond // пауза между просьбами
	arqTick    = 20 * time.Millisecond
	arqMaxGap  = 256 // больший скачок номера - сброс состояния, не потери
	arqNackMax = 300 // номеров в одном кадре-запросе (<= goloomMaxFragData/2)
	// Бюджет повторов: каждая новая датаграмма даёт полжетона, повтор тратит один.
	// Без него при перегрузке повторы забивали канал ещё сильнее (обвал до 3%).
	arqBudgetPerSend = 0.5
	arqBudgetPerSec  = 20 // и столько в секунду всегда: редкому трафику повтор нужнее всего
	arqBudgetMax     = 64
)

// ReplayWindow - окно защиты от повторов DTLS поверх goloom: перепосланная датаграмма
// приходит на десятки-сотни записей позже соседних, окно по умолчанию (64) её бы отбросило.
const ReplayWindow = 2048

// arqTx - отправленное одному получателю.
type arqTx struct {
	next uint16
	ring [arqRing][][]byte // RTP-нагрузки датаграммы по номеру % arqRing
	ids  [arqRing]uint16
}

// arqRx - принятое от одного отправителя.
type arqRx struct {
	init    bool
	max     uint16
	got     [arqRing]bool
	missing map[uint16]*arqMiss
}

type arqMiss struct {
	tries int
	next  time.Time
}

type arqState struct {
	mu sync.Mutex
	tx map[uint32]*arqTx // ключ - получатель (у клиента 0)
	rx map[uint32]*arqRx // ключ - отправитель
}

func newARQ() *arqState {
	return &arqState{tx: map[uint32]*arqTx{}, rx: map[uint32]*arqRx{}}
}

// nextID - номер очередной датаграммы для получателя (вызывается под wmuRTP).
func (a *arqState) nextID(dst uint32) uint16 {
	a.mu.Lock()
	defer a.mu.Unlock()
	t := a.tx[dst]
	if t == nil {
		t = &arqTx{}
		a.tx[dst] = t
	}
	t.next++
	return t.next
}

func (a *arqState) remember(dst uint32, id uint16, pls [][]byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if t := a.tx[dst]; t != nil {
		t.ring[id%arqRing], t.ids[id%arqRing] = pls, id
	}
}

func (a *arqState) lookup(dst uint32, id uint16) [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	if t := a.tx[dst]; t != nil && t.ids[id%arqRing] == id {
		return t.ring[id%arqRing]
	}
	return nil
}

// accept отмечает собранную датаграмму id от src; false - дубликат (уже отдана).
func (a *arqState) accept(src uint32, id uint16, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.rx[src]
	if r == nil {
		r = &arqRx{missing: map[uint16]*arqMiss{}}
		a.rx[src] = r
	}
	if !r.init {
		r.init, r.max = true, id
		r.got[id%arqRing] = true
		return true
	}
	d := int16(id - r.max)
	switch {
	case d > arqMaxGap || d < -arqRing/2:
		// Отправитель перезапустился или долгий разрыв: начинаем заново.
		*r = arqRx{init: true, max: id, missing: map[uint16]*arqMiss{}}
		r.got[id%arqRing] = true
		return true
	case d > 0:
		for k := r.max + 1; k != id; k++ {
			r.got[k%arqRing] = false
			r.missing[k] = &arqMiss{next: now}
		}
		r.got[id%arqRing] = false
		r.max = id
	}
	if r.got[id%arqRing] {
		return false
	}
	r.got[id%arqRing] = true
	delete(r.missing, id)
	return true
}

// has: датаграмма id от src уже отдана (копию не собираем заново).
func (a *arqState) has(src uint32, id uint16) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.rx[src]
	if r == nil || !r.init {
		return false
	}
	d := int16(r.max - id)
	return d >= 0 && d < arqRing/2 && r.got[id%arqRing]
}

// due собирает номера, которые пора перезапросить, по отправителям.
func (a *arqState) due(now time.Time) map[uint32][]uint16 {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out map[uint32][]uint16
	for src, r := range a.rx {
		for id, m := range r.missing {
			if m.tries >= arqTries || int16(r.max-id) >= arqRing/2 {
				delete(r.missing, id)
				continue
			}
			if now.Before(m.next) {
				continue
			}
			m.tries++
			m.next = now.Add(arqRetry)
			if out == nil {
				out = map[uint32][]uint16{}
			}
			if len(out[src]) < arqNackMax {
				out[src] = append(out[src], id)
			}
		}
	}
	return out
}

// forget убирает состояние ушедшего участника.
func (a *arqState) forget(peer uint32) {
	a.mu.Lock()
	delete(a.tx, peer)
	delete(a.rx, peer)
	a.mu.Unlock()
}

// arqLoop шлёт запросы повторов, пока сессия жива.
func (s *Session) arqLoop() {
	t := time.NewTicker(arqTick)
	defer t.Stop()
	nextPerf := time.Now().Add(goloomPerfEvery)
	for {
		select {
		case <-s.closed:
			return
		case now := <-t.C:
			if now.After(nextPerf) { // режим клиента сервер мог потерять или перезапуститься
				nextPerf = now.Add(goloomPerfEvery)
				s.sendPerf()
			}
			for src, ids := range s.arq.due(now) {
				s.sendNack(src, ids)
			}
		}
	}
}

// sendNack: кадр cnt=0 со списком номеров. Клиент адресует серверу dst=0 (так сервер
// принимает от клиентов), сервер - конкретному клиенту.
func (s *Session) sendNack(src uint32, ids []uint16) {
	dst := src
	if !s.server {
		dst = 0
	}
	body := make([]byte, 2*len(ids))
	for i, id := range ids {
		binary.BigEndian.PutUint16(body[2*i:], id)
	}
	s.stats.nackSent.Add(uint64(len(ids)))
	s.wmuRTP.Lock()
	defer s.wmuRTP.Unlock()
	_ = s.writeRTPLocked(s.frame(dst, 0, 0, 0, body))
}

// onNack перепосылает запрошенные датаграммы получателю from.
func (s *Session) onNack(from uint32, body []byte) {
	dst := from
	if !s.server {
		dst = 0
	}
	s.wmuRTP.Lock()
	defer s.wmuRTP.Unlock()
	for i := 0; i+1 < len(body); i += 2 {
		id := binary.BigEndian.Uint16(body[i:])
		pls := s.arq.lookup(dst, id)
		if len(pls) == 0 {
			continue
		}
		bmax := s.perfTo(dst).budgetMax
		if now := time.Now(); !s.budgetAt.IsZero() {
			s.resendBudget = min(s.resendBudget+now.Sub(s.budgetAt).Seconds()*arqBudgetPerSec, bmax)
			s.budgetAt = now
		} else {
			s.resendBudget, s.budgetAt = bmax/2, now
		}
		if s.resendBudget < 1 {
			s.stats.resendSkipped.Add(1)
			continue
		}
		s.resendBudget--
		for _, pl := range pls {
			s.stats.resent.Add(1)
			_ = s.writeRTPLocked(pl)
		}
	}
}
