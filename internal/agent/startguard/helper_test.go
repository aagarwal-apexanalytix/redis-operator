package startguard

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

const limit = 2 * time.Minute

func parked(d time.Duration, change ...func(*Parked)) Parked {
	s := Parked{For: d, Alone: d, Able: d, Unled: d, Limit: limit, FailoverTimeout: 30 * time.Second}
	for _, c := range change {
		c(&s)
	}
	return s
}

func asked(d time.Duration) func(*Parked) { return func(s *Parked) { s.Asked = d } }
func refused(s *Parked)                   { s.Asked, s.Refused = time.Second, true }

func blind(s *Parked) { s.Blind = true }

func nameless(s *Parked) { s.Names = NamesBack }

// gone is a look in which DNS knows no other pod.
func gone(v *View) *View { v.Names, v.Gone = true, true; return v }

func running(v *View) *View { v.Failover = true; return v }

func number(n int, v *View) *View { v.Self, v.Number = names[n], n; return v }

var nextTests = []struct {
	name  string
	view  *View
	state Parked
	act   Act
	pod   string
	alarm bool
}{
	{"young, nothing to say", self0("", pod(1), pod(2)), parked(30 * time.Second), Stay, "", false},
	{"alarm before the limit", self0("", pod(1), pod(2)), parked(90 * time.Second), Stay, "", true},
	{"a look without any answer a moment ago", self0("", pod(1), pod(2)), parked(limit, blind), Stay, "", true},
	{"the set has a master", self0("", pod(1, master), pod(2)), parked(limit), Stay, "", false},
	{"a failover runs", running(self0("r-0", pod(1), pod(2))), parked(limit), Stay, "", true},
	{"all empty, the named one", self0("r-2", pod(1), pod(2)), parked(limit), Promote, "r-2", true},
	{"all empty, this pod is named", self0("r-0", pod(1), pod(2)), parked(limit), Promote, "r-0", true},
	{"all empty, no Sentinel, the lowest", self0("", pod(1), pod(2)), parked(limit), Promote, "r-0", true},
	{"named pod is silent, the lowest that answers", self0("r-1", pod(1, silent), pod(2)), parked(limit), Promote, "r-0", true},
	{"r-1 waits for its turn", number(1, self0("", pod(0), pod(2))), parked(limit + 29*time.Second), Stay, "", true},
	{"r-1 takes the lowest when it is its turn", number(1, self0("", pod(0), pod(2))), parked(limit + 30*time.Second), Promote, "r-0", true},
	{"r-1 when r-0 is silent", number(1, self0("", pod(0, silent), pod(2))), parked(limit + 30*time.Second), Promote, "r-1", true},
	{"a pod loads", self0("r-0", pod(1, busy), pod(2)), parked(limit), Stay, "", true},
	{"data, a majority: Sentinel is asked", self0("r-0", pod(1, keys(5)), pod(2)), parked(limit), Ask, "", true},
	{"asked a moment ago", self0("r-0", pod(1, keys(5)), pod(2)), parked(limit, asked(10*time.Second)), Stay, "", true},
	{"Sentinel refused", self0("r-0", pod(1, keys(5)), pod(2)), parked(limit, refused), Promote, "r-1", true},
	{"no switch in time", self0("r-0", pod(1, keys(5)), pod(2)), parked(limit, asked(30*time.Second)), Promote, "r-1", true},
	{"data, no majority", self0("", pod(1), pod(2, keys(5))), parked(limit), Promote, "r-2", true},
	{"data that can be read wins over a silent pod", self0("", pod(1, silent), pod(2, keys(5))), parked(limit), Promote, "r-2", true},
	{"sees nobody", self0("", pod(1, silent), pod(2, silent)), parked(9 * time.Minute), Stay, "", true},
	{"sees nobody for 10 minutes", gone(self0("", pod(1, silent), pod(2, silent))), parked(10 * time.Minute), Promote, "r-0", true},
	{"sees nobody, DNS was away", gone(self0("", pod(1, silent), pod(2, silent))), parked(10*time.Minute, nameless, func(s *Parked) { s.Able-- }), Stay, "", true},
	{"sees nobody, DNS does not answer for one of them", func(v *View) *View { v.Names = true; return v }(self0("", pod(1, silent), pod(2, silent))), parked(20 * time.Minute), Stay, "", true},
	{"sees nobody, DNS does not answer now", self0("", pod(1, silent), pod(2, silent)), parked(20 * time.Minute), Stay, "", true},
}

func TestNext(t *testing.T) {
	for _, tt := range nextTests {
		t.Run(tt.name, func(t *testing.T) {
			got := Next(tt.view, tt.state)
			assert.Equal(t, tt.act, got.Act)
			assert.Equal(t, tt.pod, got.Pod)
			assert.Equal(t, tt.alarm, got.Alarm != "", got.Alarm)
		})
	}
}

func TestNextNamesTheSilentPod(t *testing.T) {
	got := Next(self0("", pod(1), pod(2, silent)), parked(limit))
	assert.Equal(t, "r-0", got.Pod)
	assert.Contains(t, got.Alarm, "r-2 is silent")
}

func TestLimit(t *testing.T) {
	assert.Equal(t, 2*time.Minute, Limit(5*time.Second, 30*time.Second))
}
