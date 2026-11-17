package main

import (
	"math/rand"
	"testing"
)

// Тесты режима source=self без стенда. Пока заглушки parsePodOrdinal и
// slotSeed не заполнены, TestParsePodOrdinal и TestSlotSeeds падают — это
// критерий приёмки заглушек, а не поломка.

func TestParsePodOrdinal(t *testing.T) {
	ok := map[string]int{
		"worker-0":  0,
		"worker-7":  7,
		"worker-15": 15,
	}
	for name, want := range ok {
		got, err := parsePodOrdinal(name)
		if err != nil || got != want {
			t.Errorf("parsePodOrdinal(%q) = %d, %v; want %d", name, got, err, want)
		}
	}

	bad := []string{
		"",
		"worker-",
		"worker-01",               // ведущий ноль — не имя, которое даёт StatefulSet
		"worker--1",               // минус
		"worker-7f4f55cf58-2k4gr", // под Deployment
		"worker-7f4f55cf58-24567", // под Deployment, суффикс целиком из цифр
		"auction-worker-3",        // чужой набор
		"observer-0",
	}
	for _, name := range bad {
		if got, err := parsePodOrdinal(name); err == nil {
			t.Errorf("parsePodOrdinal(%q) = %d без ошибки", name, got)
		}
	}
}

func TestSlotSeeds(t *testing.T) {
	const slots = 16 * 24 // R_max · c (И-18)

	seen := make(map[int64]int, slots)
	for g := 0; g < slots; g++ {
		s := slotSeed(42, g)
		if prev, dup := seen[s]; dup {
			t.Fatalf("slotSeed(42, %d) = slotSeed(42, %d) = %d", g, prev, s)
		}
		seen[s] = g
		if again := slotSeed(42, g); again != s {
			t.Fatalf("slotSeed(42, %d) недетерминирован: %d, %d", g, s, again)
		}
	}

	// Другое базовое семя не должно переиспользовать семена прежнего прогона
	// ни на одном слоте — иначе «перемер на других семенах» (урок 6) частично
	// повторяет прежний.
	for g := 0; g < slots; g++ {
		if prev, dup := seen[slotSeed(43, g)]; dup {
			t.Fatalf("slotSeed(43, %d) совпал с slotSeed(42, %d)", g, prev)
		}
	}
}

func TestSampleRange(t *testing.T) {
	// Ширина 41 — фактическая ширина слота при K=16000, R_max·c=384.
	lr := lotRange{lo: 4101, hi: 4141}
	r := rand.New(rand.NewSource(1))
	buf := make([]int64, 0, 4)

	for n := 0; n < 100_000; n++ {
		buf = sampleRange(r, lr, 4, buf)
		if len(buf) != 4 {
			t.Fatalf("итерация %d: %d id вместо 4", n, len(buf))
		}
		for j, id := range buf {
			if id < lr.lo || id > lr.hi {
				t.Fatalf("итерация %d: id %d вне [%d,%d]", n, id, lr.lo, lr.hi)
			}
			if j > 0 && id <= buf[j-1] {
				t.Fatalf("итерация %d: %v не строго по возрастанию (И-05)", n, buf)
			}
		}
	}

	// m = ширине: обязан вернуть весь диапазон, а не зациклиться.
	full := sampleRange(r, lotRange{lo: 10, hi: 13}, 4, nil)
	if len(full) != 4 || full[0] != 10 || full[3] != 13 {
		t.Fatalf("m = ширине: %v", full)
	}
}

func TestSampleRangeNoAlloc(t *testing.T) {
	lr := lotRange{lo: 1, hi: 41}
	r := rand.New(rand.NewSource(1))
	buf := make([]int64, 0, 4)
	allocs := testing.AllocsPerRun(1000, func() {
		buf = sampleRange(r, lr, 4, buf)
	})
	if allocs != 0 {
		t.Fatalf("sampleRange аллоцирует: %.1f на вызов", allocs)
	}
}
