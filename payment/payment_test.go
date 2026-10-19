package payment

import "testing"

func TestTransitions(t *testing.T) {
	all := []Status{RequiresConfirmation, Processing, Succeeded, Failed, Refunded}
	allowed := map[[2]Status]bool{
		{RequiresConfirmation, Processing}: true,
		{Processing, Succeeded}:            true,
		{Processing, Failed}:               true,
		{Succeeded, Refunded}:              true,
	}
	for _, from := range all {
		for _, to := range all {
			if got := CanTransition(from, to); got != allowed[[2]Status{from, to}] {
				t.Errorf("CanTransition(%s, %s) = %v", from, to, got)
			}
		}
	}
	for _, s := range all {
		if !s.Valid() {
			t.Errorf("%s not valid", s)
		}
		if want := s == Failed || s == Refunded; s.Final() != want {
			t.Errorf("%s.Final() = %v", s, !want)
		}
	}
	if Status("paid").Valid() || Scenario("bank_down").Valid() || !ScenarioBankTimeout.Valid() {
		t.Error("validity is wrong")
	}
}

func TestRandomString(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		s := RandomString(20)
		if len(s) != 20 || seen[s] {
			t.Fatalf("bad or repeated ID %q", s)
		}
		for _, c := range s {
			if !('0' <= c && c <= '9' || 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z') {
				t.Fatalf("bad character in %q", s)
			}
		}
		seen[s] = true
	}
}

func TestFee(t *testing.T) {
	for amount, want := range map[int64]int64{1: 0, 49: 0, 50: 1, 99: 1, 100: 2, 12_345: 246, MaxAmount: MaxAmount / 50} {
		if got := Fee(amount); got != want {
			t.Errorf("Fee(%d) = %d, want %d", amount, got, want)
		}
	}
}
