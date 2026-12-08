package rank

import "testing"

func TestPronounceable(t *testing.T) {
	for _, n := range []string{"anona", "reviver", "abba", "level", "civic", "kayak", "lorol"} {
		if !Pronounceable(n) {
			t.Errorf("%s should be pronounceable", n)
		}
	}
	for _, n := range []string{"zsqqsz", "xkkx", "qwwq", "bcdcb", "aa_aa", "12321"} {
		if Pronounceable(n) {
			t.Errorf("%s should not be pronounceable", n)
		}
	}
}

func TestPalindromeBonusOnlyWhenPronounceable(t *testing.T) {
	if got, want := Value("zsqqsz", "pal6", 0), Value("zsqqsa", "other", 0); got != want {
		t.Errorf("zsqqsz gets %d, want the plain 6-letter value %d", got, want)
	}
	if Value("anona", "pal5", 0) <= Value("anonb", "other", 0) {
		t.Error("a pronounceable palindrome should still get its bonus")
	}
}
