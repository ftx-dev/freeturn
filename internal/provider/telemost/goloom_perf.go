package telemost

import "time"

// Режим производительности потока встречи: сколько лишнего трафика тратим на борьбу с
// потерями SFU (~30%). Повтор по запросу стоит круг туда-обратно, копия - сразу.
const (
	PerfEco      = "eco"      // меньше трафика: урезанный бюджет повторов
	PerfBalanced = "balanced" // по умолчанию
	PerfFast     = "fast"     // мелкие датаграммы дважды, больше бюджет повторов
)

// perfCopyMax: копии - только мелким датаграммам (ACK TCP, рукопожатия, DNS): их потеря
// тормозит TCP сильнее всего, а трафика они почти не добавляют. Удвоение всего потока
// в живом тесте упёрлось в полосу и потеряло больше, чем спасло.
const perfCopyMax = 256

type perfParams struct {
	budgetPerSend float64 // жетонов повтора за отправленную датаграмму
	budgetMax     float64
	copies        int // сколько раз слать каждый кадр
}

func perfFor(mode string) perfParams {
	switch mode {
	case PerfEco:
		return perfParams{budgetPerSend: 0.25, budgetMax: 32, copies: 1}
	case PerfFast:
		return perfParams{budgetPerSend: 1, budgetMax: 128, copies: 2}
	default:
		return perfParams{budgetPerSend: arqBudgetPerSend, budgetMax: arqBudgetMax, copies: 1}
	}
}

var perfCodes = []string{PerfBalanced, PerfEco, PerfFast} // байт подсказки - индекс

// goloomPerfIdx - idx служебного кадра (cnt=0) с режимом клиента; idx=0 - запрос повтора.
// Старый сервер такой кадр разбирает как запрос повтора без номеров и пропускает.
const (
	goloomPerfIdx   = 1
	goloomPerfEvery = 10 * time.Second
)

// SetPerf задаёт режим своей отправки; клиент сообщает его серверу, и сервер отвечает
// в том же режиме.
func (s *Session) SetPerf(mode string) {
	s.wmuRTP.Lock()
	s.perf, s.perfMode = perfFor(mode), mode
	s.wmuRTP.Unlock()
	s.sendPerf()
}

func (s *Session) sendPerf() {
	if s.server {
		return
	}
	s.wmuRTP.Lock()
	defer s.wmuRTP.Unlock()
	for i, m := range perfCodes {
		if m == s.perfMode {
			_ = s.writeRTPLocked(s.frame(0, 0, goloomPerfIdx, 0, []byte{byte(i)}))
			return
		}
	}
}

// onPerf (сервер): клиент from просит отвечать ему в своём режиме.
func (s *Session) onPerf(from uint32, body []byte) {
	if !s.server || len(body) < 1 || int(body[0]) >= len(perfCodes) {
		return
	}
	s.wmuRTP.Lock()
	if s.peerPerf == nil {
		s.peerPerf = map[uint32]perfParams{}
	}
	s.peerPerf[from] = perfFor(perfCodes[body[0]])
	s.wmuRTP.Unlock()
}

// perfTo - режим отправки получателю dst (под wmuRTP).
func (s *Session) perfTo(dst uint32) perfParams {
	if p, ok := s.peerPerf[dst]; ok && s.server {
		return p
	}
	if s.perf.copies == 0 {
		return perfFor("")
	}
	return s.perf
}
