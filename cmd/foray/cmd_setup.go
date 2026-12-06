package main

import (
	"fmt"
	"time"

	"github.com/Olian04/foray/core"
)

func (a *app) cmdInit(args []string) int {
	fs := a.flagSet("init")
	cfgPath := configFlag(fs)
	create := fs.Bool("create-namespace", false, "create the namespace if it is missing")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a target"); code >= 0 {
		return code
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	rep, err := c.Init(background(), pos[0], core.InitOptions{CreateNamespace: *create})
	if err != nil {
		return a.failf("%v", err)
	}
	if rep.NamespaceCreated {
		fmt.Fprintf(a.stdout, "created namespace\n")
	}
	fmt.Fprintf(a.stdout, "target %s: Kubernetes %s\n", rep.Target, rep.ServerVersion)
	for _, ck := range rep.Checks {
		mark := "ok"
		if !ck.Allowed {
			mark = "DENIED"
		}
		opt := ""
		if ck.Optional {
			opt = " (optional)"
		}
		fmt.Fprintf(a.stdout, "  %-7s %s %s%s\n", mark, ck.Verb, ck.Resource, opt)
	}
	for _, w := range rep.Warnings {
		fmt.Fprintf(a.stderr, "foray: warning: %s\n", w)
	}
	if !rep.OK() {
		for _, p := range rep.Problems {
			fmt.Fprintf(a.stderr, "foray: problem: %s\n", p)
		}
		return 1
	}
	fmt.Fprintf(a.stdout, "ready\n")
	return 0
}

func (a *app) cmdDoctor(args []string) int {
	fs := a.flagSet("doctor")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 0, ""); code >= 0 {
		return code
	}
	var opts []core.Option
	if a.checker != nil {
		opts = append(opts, core.WithImageChecker(a.checker))
	}
	c, code := a.load(*cfgPath, opts...)
	if code >= 0 {
		return code
	}
	reps, err := c.Doctor(background(), splitList(*on))
	if err != nil {
		return a.errf("%v", err)
	}
	bad := 0
	for _, r := range reps {
		status := "ok"
		if !r.OK() {
			status = "PROBLEMS"
			bad++
		}
		fmt.Fprintf(a.stdout, "%s: %s (context %s, namespace %s, max lifetime %s", r.Target, status, r.Context, r.Namespace, r.LifetimeCap.Round(time.Minute))
		if r.Protected {
			fmt.Fprint(a.stdout, ", protected")
		}
		if r.Reachable {
			fmt.Fprintf(a.stdout, ", Kubernetes %s", r.ServerVersion)
		}
		fmt.Fprintln(a.stdout, ")")
		for _, im := range r.Images {
			state := "not checked"
			switch {
			case im.Checked && im.Err != nil:
				state = "unknown"
			case im.Checked && im.Present:
				state = "found"
			case im.Checked:
				state = "MISSING"
			}
			fmt.Fprintf(a.stdout, "  image %-8s %s (%s)\n", im.Runtime, im.Image, state)
		}
		for _, w := range r.Warnings {
			fmt.Fprintf(a.stdout, "  warning: %s\n", w)
		}
		for _, p := range r.Problems {
			fmt.Fprintf(a.stdout, "  problem: %s\n", p)
		}
	}
	if bad > 0 {
		return 1
	}
	return 0
}

func (a *app) cmdImages(args []string) int {
	if len(args) == 0 || args[0] != "sync" {
		return a.errf("usage: foray images sync [--on <targets>] [--platform <os/arch>]")
	}
	fs := a.flagSet("images sync")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	platform := fs.String("platform", "", "copy only this platform, e.g. linux/arm64")
	pos, exit := a.parse(fs, args[1:])
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 0, ""); code >= 0 {
		return code
	}
	syncer, err := a.newSyncer(*platform)
	if err != nil {
		return a.errf("%v", err)
	}
	c, code := a.load(*cfgPath, core.WithImageSyncer(syncer))
	if code >= 0 {
		return code
	}
	results, err := c.SyncImages(background(), core.SyncRequest{
		Targets: splitList(*on),
		Progress: func(r core.SyncResult) {
			switch {
			case r.Err != nil:
				fmt.Fprintf(a.stderr, "FAILED     %s -> %s: %v\n", r.Source, r.Dest, r.Err)
			case r.Copied:
				fmt.Fprintf(a.stdout, "copied     %s -> %s\n", r.Source, r.Dest)
			default:
				fmt.Fprintf(a.stdout, "up to date %s\n", r.Dest)
			}
		},
	})
	if len(results) == 0 && err == nil {
		fmt.Fprintln(a.stderr, "foray: nothing to sync (no target mirrors or overrides an image)")
	}
	if err != nil {
		return 1
	}
	return 0
}
