package messenger

import "testing"

func TestCensor(t *testing.T) {
	got := Censor("Hello damn world and idiot spam", []string{"damn", "idiot", "spam"})
	want := "Hello **** world and ***** ****"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestCensorCaseInsensitive(t *testing.T) {
	got := Censor("Damn DAMN", []string{"damn"})
	want := "**** ****"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestBlockList(t *testing.T) {
	b := &BlockList{}
	b.Add("bob")
	b.Add("bob")
	if !b.Contains("bob") || len(b.Blocked) != 1 {
		t.Fatalf("unexpected list: %+v", b)
	}
	b.Remove("bob")
	if b.Contains("bob") {
		t.Fatal("bob should be removed")
	}
}
