package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"

	"gopkg.in/yaml.v3"

	"zipf"
)

const bisectSeed = 42

type arm struct {
	ID   string  `yaml:"arm_id"`
	K    int32   `yaml:"k"`
	M    int     `yaml:"m"`
	KEff float64 `yaml:"k_eff"`
}

func main() {
	armsPath := flag.String("arms", "", "путь к experiments/arms.yaml")
	sets := flag.Int("sets", 0, "сетов на один шаг бисекции (10^6 по решению 32)")
	verifySets := flag.Int("verify-sets", 0, "сетов на каждое из пяти семян проверки")
	tol := flag.Float64("tol", 0, "относительный допуск приёмки: 0.02 = ±2 %")
	write := flag.Bool("write", false, "записать s и k_eff_measured в arms.yaml")
	flag.Parse()

	if *armsPath == "" || *sets <= 0 || *verifySets <= 0 || *tol <= 0 {
		flag.Usage()
		os.Exit(2)
	}

	data, err := os.ReadFile(*armsPath)
	if err != nil {
		log.Fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		log.Fatal(err)
	}
	nodes := armNodes(&doc)
	if len(nodes) == 0 {
		log.Fatalf("%s: не найдено ни одного арма — проверь структуру файла", *armsPath)
	}
	kDoc, kDocOK := rootInt(&doc, "k") // K, если он задан один раз на весь файл

	fmt.Printf("# kcal: arms=%s sets=%d verify-sets=%d tol=%.3f seed=%d\n",
		*armsPath, *sets, *verifySets, *tol, bisectSeed)

	failed := false
	for _, n := range nodes {
		var a arm
		if err := n.Decode(&a); err != nil {
			log.Fatal(err)
		}
		if a.ID == "" {
			log.Fatal("арм без arm_id — проверь имена ключей в тегах struct arm")
		}
		if a.KEff == 0 { // таргета нет только у a_ctl_inf (K_eff → ∞)
			fmt.Printf("%-12s пропущен: нет k_eff\n", a.ID)
			continue
		}
		if a.K == 0 && kDocOK {
			a.K = kDoc
		}
		if a.K <= 0 || a.M <= 0 {
			log.Fatalf("%s: не прочитаны k (%d) или m (%d) — проверь имена ключей", a.ID, a.K, a.M)
		}

		s, err := calibrate(a.K, a.M, a.KEff, *sets, bisectSeed)
		if err != nil {
			fmt.Printf("%-12s ОШИБКА: %v\n", a.ID, err)
			failed = true
			continue
		}
		mean, sd, err := verify(a.K, a.M, s, *verifySets)
		if err != nil {
			log.Fatal(err)
		}

		dev := mean/a.KEff - 1
		status := "OK"
		if math.Abs(dev) > *tol {
			status = "FAIL"
			failed = true
		}
		fmt.Printf("%-12s m=%d target=%7.1f s=%.4f K_eff=%7.1f ± %4.1f dev=%+.2f%% %s\n",
			a.ID, a.M, a.KEff, s, mean, sd, 100*dev, status)

		if *write && status == "OK" { // арм вне допуска в файл не попадает
			setKey(n, "s", fmt.Sprintf("%.4f", s))
			setKey(n, "k_eff_measured", fmt.Sprintf("%.1f", mean))
		}
	}

	if *write {
		var out bytes.Buffer
		enc := yaml.NewEncoder(&out)
		enc.SetIndent(2) // по умолчанию 4 — иначе дифф покажет изменённым весь файл
		if err := enc.Encode(&doc); err != nil {
			log.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(*armsPath, out.Bytes(), 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if failed {
		os.Exit(1)
	}
}

func armNodes(doc *yaml.Node) []*yaml.Node {
	if len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	if root.Kind == yaml.SequenceNode {
		return root.Content
	}
	for i := 0; i+1 < len(root.Content); i += 2 { // мапа хранится парами ключ, значение
		if root.Content[i].Value == "arms" && root.Content[i+1].Kind == yaml.SequenceNode {
			return root.Content[i+1].Content
		}
	}
	return nil
}

func rootInt(doc *yaml.Node, key string) (int32, bool) {
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return 0, false
	}
	root := doc.Content[0]
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == key {
			var v int32
			if err := root.Content[i+1].Decode(&v); err != nil {
				return 0, false
			}
			return v, true
		}
	}
	return 0, false
}

func setKey(m *yaml.Node, key, value string) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			v := m.Content[i+1]
			v.Kind, v.Tag, v.Style, v.Value, v.Content = yaml.ScalarNode, "!!float", 0, value, nil
			return
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: value})
}

func measure(d *zipf.Dist, m, sets int, seed int64) (float64, error) {
	r := rand.New(rand.NewSource(seed))
	c := zipf.NewCounter(d.K(), m)
	buf := make([]int32, m)
	for i := 0; i < sets; i++ {
		set, err := d.SampleSet(r, m, buf)
		if err != nil {
			return 0, err
		}
		c.Add(set)
	}
	ke, _ := c.Keff()
	if math.IsNaN(ke) || math.IsInf(ke, 0) {
		return 0, fmt.Errorf("K_eff не определено при sets=%d", sets)
	}
	return ke, nil
}

func calibrate(k int32, m int, target float64, sets int, seed int64) (float64, error) {
	keffAt := func(s float64) (float64, error) {
		d, err := zipf.New(k, s)
		if err != nil {
			return 0, err
		}
		return measure(d, m, sets, seed)
	}

	s1 := marginalRoot(k, target)
	sLow, sHigh := max(0.05, s1-0.05), min(3.0, s1+0.15)

	kLow, err := keffAt(sLow)
	if err != nil {
		return 0, err
	}
	kHigh, err := keffAt(sHigh)
	if err != nil {
		return 0, err
	}
	if !(kHigh <= target && target <= kLow) { // K_eff(s) убывает
		return 0, fmt.Errorf("target %.1f outside [%.1f, %.1f] for s in [%.3f, %.3f]",
			target, kHigh, kLow, sLow, sHigh)
	}

	const sEps = 1e-4
	for sHigh-sLow > sEps {
		mid := (sLow + sHigh) / 2
		ke, err := keffAt(mid)
		if err != nil {
			return 0, err
		}
		if ke > target {
			sLow = mid
		} else {
			sHigh = mid
		}
	}
	return (sLow + sHigh) / 2, nil
}

func marginalRoot(k int32, target float64) float64 {
	lo, hi := 0.05, 3.0
	for hi-lo > 1e-6 {
		mid := (lo + hi) / 2
		d, _ := zipf.New(k, mid)
		if d.KeffMarginal() > target {
			lo = mid
		} else {
			hi = mid
		}
	}
	return (lo + hi) / 2
}

func verify(k int32, m int, s float64, sets int) (mean, sd float64, err error) {
	d, err := zipf.New(k, s)
	if err != nil {
		return 0, 0, err
	}
	var xs [5]float64
	for i := range xs {
		if xs[i], err = measure(d, m, sets, int64(1001+i)); err != nil {
			return 0, 0, err
		}
		mean += xs[i] / 5
	}
	for _, x := range xs {
		sd += (x - mean) * (x - mean) / 4
	}
	return mean, math.Sqrt(sd), nil
}
