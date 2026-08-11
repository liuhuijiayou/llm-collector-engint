package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer"
)

// runKVEventSim 是 `lucario kvevent-sim` 子命令入口。
// 解析参数、启动 pprof 采集、运行仿真并输出 JSON 报告。
func runKVEventSim(args []string) error {
	fs := flag.NewFlagSet("kvevent-sim", flag.ExitOnError)

	var cfg consumer.SimConfig
	fs.IntVar(&cfg.Instances, "instances", 2000, "number of instances (each with unique cluster/podUID/podIP/sequence)")
	fs.Float64Var(&cfg.MsgPerSec, "qps", 1.0, "messages per second per instance (open-loop offered rate)")
	fs.IntVar(&cfg.HashesPerMsg, "hashes-per-msg", 4000, "hash blocks per message")

	fs.IntVar(&cfg.EventsPerMsg, "events-per-msg", 0, "KV events per message (0 = derive from hashes-per-event)")
	fs.IntVar(&cfg.HashesPerEvnt, "hashes-per-event", 0, "hashes per event (0 = derive from events-per-msg)")

	fs.DurationVar(&cfg.Duration, "duration", 30*time.Second, "measurement duration")
	fs.DurationVar(&cfg.Warmup, "warmup", 0, "warmup duration (excluded from percentiles)")
	fs.Int64Var(&cfg.Seed, "seed", 42, "random seed for reproducibility")

	fs.Float64Var(&cfg.AddRatio, "add-ratio", 1.0, "fraction of BlockStored messages")
	fs.Float64Var(&cfg.RemoveRatio, "remove-ratio", 0.0, "fraction of BlockRemoved messages (hit resident hashes)")
	fs.Float64Var(&cfg.ClearRatio, "clear-ratio", 0.0, "fraction of AllBlocksCleared messages (exclusive batch)")
	fs.IntVar(&cfg.TargetResident, "target-resident", 0, "target resident hashes per instance; excess triggers removes (0 = 8x hashes-per-msg)")

	fs.IntVar(&cfg.DPRank, "dp-rank", 1, "attn_dp_rank count per instance")

	fs.IntVar(&cfg.HotInstances, "hot-instances", 0, "number of hot instances")
	fs.Float64Var(&cfg.HotFactor, "hot-factor", 5, "hot instance QPS multiplier")
	fs.Float64Var(&cfg.BurstRatio, "burst-ratio", 0, "fraction of messages arriving in bursts")
	fs.IntVar(&cfg.BurstSize, "burst-size", 8, "messages per burst")
	fs.Float64Var(&cfg.JitterRatio, "jitter", 0, "inter-arrival jitter amplitude 0..1")

	fs.Float64Var(&cfg.DuplicateRatio, "duplicate-ratio", 0, "fraction of duplicated messages")
	fs.Float64Var(&cfg.GapRatio, "gap-ratio", 0, "fraction of dropped sequences (gaps)")
	fs.Float64Var(&cfg.ReorderRatio, "reorder-ratio", 0, "fraction of reordered message pairs")

	fs.IntVar(&cfg.ActorQueueCap, "actor-queue-cap", 64, "per-instance actor mailbox capacity")
	fs.IntVar(&cfg.ActorMaxAttemp, "actor-max-attempts", 1, "actor max retry attempts")

	cpuProfile := fs.String("cpuprofile", "", "write CPU pprof to file")
	heapProfile := fs.String("heapprofile", "", "write heap pprof to file at end")
	mutexProfile := fs.String("mutexprofile", "", "write mutex pprof to file at end")
	blockProfile := fs.String("blockprofile", "", "write block pprof to file at end")
	outJSON := fs.String("o", "", "write JSON report to file (default stdout)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	// 正式 capacity 测试默认不启用任何 profile；如启用，同一次运行最多采集一种，
	// 避免 CPU/Heap/Mutex/Block 采样相互干扰吞吐测量。SIM_PROFILE=none 由 run 脚本
	// 保证不传任何 profile flag；这里在 CLI 层再做一次硬约束。
	activeProfiles := 0
	for _, p := range []*string{cpuProfile, heapProfile, mutexProfile, blockProfile} {
		if *p != "" {
			activeProfiles++
		}
	}
	if activeProfiles > 1 {
		return fmt.Errorf("kvevent-sim: at most one profile may be enabled per run (got %d); use SIM_PROFILE to select one of cpu|heap|mutex|block", activeProfiles)
	}

	// mutex/block profile 需要在运行前开启采样
	if *mutexProfile != "" {
		runtime.SetMutexProfileFraction(5)
	}
	if *blockProfile != "" {
		runtime.SetBlockProfileRate(1)
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			f.Close()
			return err
		}
		// CPU Profile 必须在强制 GC 和 Heap Profile 前停止：用 defer 关闭文件，
		// 但 StopCPUProfile 在 RunKVEventSim 返回后、heap profile 前显式调用。
		defer f.Close()
	}

	ctx := context.Background()
	report, err := consumer.RunKVEventSim(ctx, cfg)
	if err != nil {
		return err
	}

	// CPU Profile 必须在强制 GC 和 Heap Profile 前停止：
	// RunKVEventSim 结束后立即 StopCPUProfile，确保 CPU 采样不包含
	// 后续 runtime.GC() 和 heap profile 写入的开销。
	if *cpuProfile != "" {
		pprof.StopCPUProfile()
	}

	// heap profile（运行结束后的在堆对象）
	if *heapProfile != "" {
		f, err := os.Create(*heapProfile)
		if err != nil {
			return err
		}
		runtime.GC()
		if err := pprof.WriteHeapProfile(f); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}
	if *mutexProfile != "" {
		f, err := os.Create(*mutexProfile)
		if err != nil {
			return err
		}
		if err := pprof.Lookup("mutex").WriteTo(f, 0); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}
	if *blockProfile != "" {
		f, err := os.Create(*blockProfile)
		if err != nil {
			return err
		}
		if err := pprof.Lookup("block").WriteTo(f, 0); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if *outJSON != "" {
		if err := os.WriteFile(*outJSON, data, 0o644); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "wrote report to %s\n", *outJSON)
	} else {
		fmt.Println(string(data))
	}
	return nil
}
