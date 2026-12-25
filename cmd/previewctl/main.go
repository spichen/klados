package main

import (
	"os"

	"github.com/preview-op/preview-env-operator/internal/cli"
)

func main() {
	if err := cli.NewRootCmd().Execute(); err != nil {
		os.Exit(1)
	}
}
