/*
Copyright 2019 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// The external controller manager is responsible for running controller loops that
// are cloud provider dependent. It uses the API to listen to new events on resources.

package main

import (
	"context"
	"encoding/json"
	goflag "flag"
	"fmt"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/util/wait"
	cloudprovider "k8s.io/cloud-provider"
	"k8s.io/cloud-provider/app"
	"k8s.io/cloud-provider/app/config"
	"k8s.io/cloud-provider/names"
	"k8s.io/cloud-provider/options"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/logs"
	_ "k8s.io/component-base/metrics/prometheus/restclient" // for client metric registration
	_ "k8s.io/component-base/metrics/prometheus/version"    // for version metric registration
	"k8s.io/klog/v2"
	_ "k8s.io/kubernetes/pkg/features" // add the kubernetes feature gates

	_ "sigs.k8s.io/cloud-provider-huaweicloud/pkg/cloudprovider/huaweicloud"
)

// shutdownTimeout is the hard deadline of the graceful shutdown triggered by
// SIGTERM/SIGINT: the cloud provider must drain and release its leases within it,
// after which the process exits even if the drain is not finished. Together with
// klog.FlushAndExit's flush timeout it stays below the 30s the kubelet waits before it
// SIGKILLs the pod.
const shutdownTimeout = 15 * time.Second

// currentCloud holds the cloud provider created by cloudInitializer, so that the
// shutdown handler can drain it. cloudInitializer stores it as soon as
// InitCloudProvider returned it, i.e. fully constructed; the atomic store/load orders
// that construction before the shutdown goroutine reads the provider.
var currentCloud atomic.Pointer[cloudprovider.Interface]

func main() {
	ccmOptions, err := options.NewCloudControllerManagerOptions()
	if err != nil {
		klog.Fatalf("unable to initialize command options: %v", err)
	}

	fss := cliflag.NamedFlagSets{}
	aliases := names.CCMControllerAliases()
	// wait.NeverStop: the core app controllers run until the process exits. On
	// SIGTERM/SIGINT the shutdown handler below drains the cloud provider and exits
	// the process; the core app's own leader lease is not released then and is taken
	// over by a standby after its LeaseDuration (30s).
	command := app.NewCloudControllerManagerCommand(ccmOptions, cloudInitializer, app.DefaultInitFuncConstructors, aliases, fss, wait.NeverStop)

	// TODO: once we switch everything over to Cobra commands, we can go back to calling
	// utilflag.InitFlags() (by removing its pflag.Parse() call). For now, we have to set the
	// normalize func and add the go flag set by hand.
	// Here is an sample
	pflag.CommandLine.SetNormalizeFunc(cliflag.WordSepNormalizeFunc)
	pflag.CommandLine.AddGoFlagSet(goflag.CommandLine)

	// utilflag.InitFlags()
	logs.InitLogs()
	defer logs.FlushLogs()

	// On SIGTERM/SIGINT: drain the cloud provider (e.g. release the
	// endpoint-slice-listener lease) and exit; a second signal kills the process at
	// once.
	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stopSignals()
	go handleShutdown(ctx, stopSignals, getCloudProvider, shutdownTimeout, func(code int) {
		klog.FlushAndExit(klog.ExitFlushTimeout, code)
	})

	if err := command.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err) // nolint: revive
		os.Exit(1)
	}
}

// getCloudProvider returns the cloud provider cloudInitializer created, or nil before
// cloudInitializer ran.
func getCloudProvider() cloudprovider.Interface {
	if p := currentCloud.Load(); p != nil {
		return *p
	}
	return nil
}

// shutdowner is implemented by cloud providers that can drain on shutdown; the
// huaweicloud provider releases its endpoint-slice-listener lease this way.
type shutdowner interface {
	Shutdown(context.Context) error
}

// handleShutdown waits for ctx (cancelled by signal.NotifyContext on SIGTERM/SIGINT),
// stops the signal interception so that a second signal kills the process at once,
// then drains the cloud provider within timeout and exits the process with code 0.
// It always exits: a Shutdown that fails or outlives timeout is logged, not fatal.
func handleShutdown(ctx context.Context, stopSignals func(), getCloud func() cloudprovider.Interface, timeout time.Duration, exit func(code int)) {
	<-ctx.Done()
	stopSignals()

	cloud := getCloud()
	if cloud == nil {
		// The cloud provider was not initialized (yet): there is nothing to drain.
		exit(0)
		return
	}
	drainer, ok := cloud.(shutdowner)
	if !ok {
		exit(0)
		return
	}

	// Shutdown runs in its own goroutine so that a Shutdown ignoring ctx cannot
	// keep the process alive past the timeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- drainer.Shutdown(shutdownCtx) }()
	select {
	case err := <-done:
		if err != nil {
			klog.Errorf("graceful shutdown failed: %v", err)
		}
	case <-shutdownCtx.Done():
		klog.Errorf("graceful shutdown did not finish within %s, exiting anyway: %v", timeout, shutdownCtx.Err())
	}
	exit(0)
}

func cloudInitializer(cfg *config.CompletedConfig) cloudprovider.Interface {
	cloudConfig := cfg.ComponentConfig.KubeCloudShared.CloudProvider
	logPrint("cloudConfig: ", cloudConfig)
	// initialize cloud provider with the cloud provider name and config file provided
	cloud, err := cloudprovider.InitCloudProvider(cloudConfig.Name, cloudConfig.CloudConfigFile)
	if err != nil {
		klog.Fatalf("Cloud provider could not be initialized: %v", err)
	}
	if cloud == nil {
		klog.Fatalf("Cloud provider is nil")
	}
	// Hand the provider to the shutdown handler right away: its listener election may
	// already hold the lease, which Shutdown releases. The remaining window (inside the
	// provider's constructor) only costs a slower failover.
	currentCloud.Store(&cloud)

	if !cloud.HasClusterID() {
		if cfg.ComponentConfig.KubeCloudShared.AllowUntaggedCloud {
			klog.Warning("detected a cluster without a ClusterID.  A ClusterID will be required in the future. " +
				"Please tag your cluster to avoid any future issues")
		} else {
			klog.Fatalf("no ClusterID found.  A ClusterID is required for the cloud provider to function properly. " +
				"This check can be bypassed by setting the allow-untagged-cloud option")
		}
	}
	return cloud
}

func logPrint(s string, a any) {
	b, err := json.Marshal(a)
	if err != nil {
		klog.ErrorDepth(1, fmt.Sprintf("error print object: %s", err))
		return
	}
	klog.Infof("%s%s", s, string(b))
}
