package sessionstate

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentClaimAndStop(t *testing.T) {
	registry:=NewMap[*Lifecycle]()
	var owners atomic.Int32
	var wg sync.WaitGroup
	for n:=0;n<200;n++ {
		wg.Add(1)
		go func(){defer wg.Done(); candidate:=NewLifecycle(); life,loaded:=registry.LoadOrStore("shared",candidate); if !loaded {owners.Add(1)}; life.Stop(); if !life.Stopped(){t.Error("stop not visible")}; _=registry.Get("shared") }()
	}
	wg.Wait()
	if owners.Load()!=1 {t.Fatalf("expected one generation owner, got %d",owners.Load())}
	current:=registry.Get("shared")
	select {case <-current.Finished(): t.Fatal("cleanup not yet complete"); default:}
	current.Finish()
	if !registry.CompareAndDelete("shared",current) {t.Fatal("cleanup failed")}
	replacement:=NewLifecycle()
	registry.Set("shared",replacement)
	if registry.CompareAndDelete("shared",current) {t.Fatal("old generation deleted replacement")}
	if registry.Get("shared")!=replacement {t.Fatal("replacement lost")}
}
func TestDifferentInstancesConcurrent(t *testing.T) {
	registry:=NewMap[int]()
	var wg sync.WaitGroup
	for n:=0;n<50;n++ {wg.Add(1); go func(n int){defer wg.Done(); for i:=0;i<1000;i++ {registry.Set("a",i); registry.Set("b",n); _=registry.Get("a"); registry.Delete("b")}}(n)}
	wg.Wait()
}

func TestRecoverOnlyPairedTransientSessions(t *testing.T) {
	for _, r := range []string{"", "Reconnecting", "Disconnected emitted because the websocket is closed by the server.", "Reconnect retry limit reached"} { if !CanRecover("123:3@s.whatsapp.net",r){t.Errorf("transient not recoverable: %s",r)} }
	for _, r := range []string{"Logged out: 401", "Temporary ban", "Stream replaced", "Pairing required", "Manually disconnected", "QR timeout", "unknown"} { if CanRecover("123:3@s.whatsapp.net",r){t.Errorf("unsafe automatic reconnect: %s",r)} }
	if CanRecover("",""){t.Fatal("unpaired session cannot recover")}
}
