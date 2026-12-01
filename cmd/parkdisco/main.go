package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"parkdisco/internal/disco"
)

func main() {
	mode := flag.String("mode", "web", "web 或 selftest")
	addr := flag.String("addr", ":8080", "网页监听地址")
	seed := flag.Int64("seed", 20261202, "固定随机种子")
	segments := flag.Int("segments", 32, "网段数量")
	devices := flag.Int("devices", 240, "设备数量")
	durationSec := flag.Int("duration", 90, "自测模拟时长（虚拟秒）")
	flag.Parse()

	dur := time.Duration(*durationSec) * time.Second

	switch *mode {
	case "selftest":
		rep := disco.RunSelfTest(*seed, *segments, *devices, dur)
		b, _ := json.MarshalIndent(rep, "", "  ")
		fmt.Println(string(b))
		if !rep.AllPass {
			log.Fatal("自测存在失败项")
		}
		fmt.Println("\n全部检查通过 ✅")
	case "web":
		sc := disco.GenScenario(*seed, *segments, *devices, 24*time.Hour)
		sim := disco.NewSim(sc, disco.Options{})
		sim.Start()
		ws := disco.NewWebServer(sim)
		go ws.Run()
		fmt.Printf("乐园服务发现模拟已启动: http://localhost%s\n", *addr)
		log.Fatal(http.ListenAndServe(*addr, ws.Handler()))
	default:
		log.Fatalf("未知模式 %q", *mode)
	}
}
