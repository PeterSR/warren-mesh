package wireguard_test

import "testing"

// portTaken is what turns a failed setup into a retry with new ports, so it
// must match a busy port that the test gave to the node and nothing else.
func TestPortTaken(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
		port int
		want bool
	}{
		{"tcp bind refused", "listen tcp 127.0.0.1:41234: bind: address already in use", 41234, true},
		{"wireguard-go bind", "Unable to update bind: listen udp 0.0.0.0:41234: bind: address already in use", 41234, true},
		{"windows wording", "listen udp 127.0.0.1:41234: bind: Only one usage of each socket address", 41234, true},
		{"plugin retries", "UDP port busy, retrying port=41234", 41234, true},
		{"plugin gives up", "cannot listen on UDP 41234: in use (another program or mesh on this host may use it; set listenPort in the Link's config)", 41234, true},
		{"another port", "listen tcp 127.0.0.1:41235: bind: address already in use", 41234, false},
		{"a longer number", "listen tcp 127.0.0.1:412345: bind: address already in use", 41234, false},
		{"a longer number before", "listen tcp 127.0.0.1:541234: bind: address already in use", 41234, false},
		{"the port with no refusal", "listening on 127.0.0.1:41234", 41234, false},
		{"another failure", "cannot bring the device up err=permission denied 41234", 41234, false},
		{"empty", "", 41234, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := portTaken(tc.line, tc.port); got != tc.want {
				t.Errorf("portTaken(%q, %d) = %v, want %v", tc.line, tc.port, got, tc.want)
			}
		})
	}
}

func TestLiveMeshPort(t *testing.T) {
	for port, want := range map[int]bool{7779: true, 7782: true, 7780: false, 41234: false} {
		if got := liveMeshPort(port); got != want {
			t.Errorf("liveMeshPort(%d) = %v, want %v", port, got, want)
		}
	}
}
