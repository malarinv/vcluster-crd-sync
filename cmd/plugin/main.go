package main

import (
	"github.com/loft-sh/vcluster-sdk/plugin"
	"github.com/malarinv/vcluster-crd-sync/pkg/syncers"
)

func main() {
	ctx := plugin.MustInit()
	plugin.MustRegister(syncers.NewTraefikMiddlewareSyncer(ctx))
	plugin.MustStart()
}
