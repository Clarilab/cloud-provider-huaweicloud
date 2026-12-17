package huaweicloud

import (
	"context"
	"sync"
	"time"

	ecsmodel "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/ecs/v2/model"
	"k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"

	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/common"
)

// securityGroupECSClient is the part of wrapper.EcsClient that the security group
// listener uses, so that its handlers can be tested without Huawei Cloud.
type securityGroupECSClient interface {
	Get(id string) (*ecsmodel.ServerDetail, error)
	GetByNodeName(name string) (*ecsmodel.ServerDetail, error)
	AssociateSecurityGroup(instanceID, securityGroupID string) error
	DisassociateSecurityGroup(instanceID, securityGroupID string) error
}

type SecurityGroupListener struct {
	kubeClient *corev1.CoreV1Client
	ecsClient  securityGroupECSClient

	securityGroupID string

	stopChannel chan struct{}
	stopOnce    sync.Once
}

// nolint: revive
func (s *SecurityGroupListener) startSecurityGroupListener() {
	if s.securityGroupID == "" {
		klog.Infof(`"security-group-id" is empty, nodes are added or removed will not be associated or disassociated 
	any security groups`)
		return
	}

	// A shutdown (or lease loss) can stop the listener before or while it starts.
	if isClosed(s.stopChannel) {
		klog.Info("SecurityGroupListener already stopped, not starting it")
		return
	}
	klog.Info("starting SecurityGroupListener")
	for {
		if isClosed(s.stopChannel) {
			klog.Info("SecurityGroupListener stopped while starting")
			return
		}
		securityGroupInformer, err := s.CreateSecurityGroupInformer()
		if err != nil {
			klog.Errorf("failed to watch kubernetes cluster node list, starting SecurityGroupListener failed: %s", err)
			continue
		}

		go securityGroupInformer.Run(s.stopChannel)
		break
	}
}

// nolint: revive
func (s *SecurityGroupListener) CreateSecurityGroupInformer() (cache.SharedIndexInformer, error) {
	// Connectivity check only; the informer's reflector manages its own
	// ResourceVersions, see nodeListWatch.
	_, err := s.kubeClient.Nodes().List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		klog.Errorf("failed to query a list of node, try again later, error: %s", err)
		time.Sleep(5 * time.Second)
		return nil, err
	}
	nodeInformer := cache.NewSharedIndexInformer(
		nodeListWatch(s.kubeClient),
		&v1.Node{},
		0,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc},
	)

	_, err = nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    s.onNodeAdd,
		UpdateFunc: func(_, _ interface{}) {},
		DeleteFunc: s.onNodeDelete,
	})
	if err != nil {
		klog.Errorf("failed to start nodeEventHandler, try again later, error: %s", err)
		time.Sleep(5 * time.Second)
		return nil, err
	}
	return nodeInformer, nil
}

// onNodeAdd associates the security group with the ECS of an added node.
func (s *SecurityGroupListener) onNodeAdd(obj interface{}) {
	kubeNode, ok := nodeFromObj(obj)
	if !ok {
		klog.Errorf("detected that a node has been added, but the type conversion failed: %#v", obj)
		return
	}
	klog.Infof("detected that a new node has been added to the cluster: %s", kubeNode.Name)

	ecsNode, err := s.nodeECS(kubeNode)
	if err != nil {
		klog.Errorf("Add node: can not get the ECS of node %s: %v", kubeNode.Name, err)
		return
	}
	err = s.ecsClient.AssociateSecurityGroup(ecsNode.Id, s.securityGroupID)
	if err != nil {
		klog.Errorf("failed to associate security group %s to ECS %s: %s", s.securityGroupID, ecsNode.Id, err)
	}
}

// onNodeDelete disassociates the security group from the ECS of a deleted node. It
// unwraps cache.DeletedFinalStateUnknown tombstones; if the ECS no longer exists (or is
// DELETED), there is nothing to disassociate.
func (s *SecurityGroupListener) onNodeDelete(obj interface{}) {
	kubeNode, ok := nodeFromObj(obj)
	if !ok {
		klog.Errorf("detected that a node has been removed, but the type conversion failed: %#v", obj)
		return
	}
	klog.Infof("detected that a node has been removed from the cluster: %s", kubeNode.Name)

	ecsNode, err := s.nodeECS(kubeNode)
	if common.IsNotFound(err) {
		klog.Infof("Delete node: the ECS of node %s no longer exists, nothing to disassociate: %v", kubeNode.Name, err)
		return
	}
	if err != nil {
		klog.Errorf("Delete node: can not get the ECS of node %s: %v", kubeNode.Name, err)
		return
	}
	err = s.ecsClient.DisassociateSecurityGroup(ecsNode.Id, s.securityGroupID)
	if err != nil {
		klog.Errorf("failed to disassociate security group %s from ECS %s: %s", s.securityGroupID, ecsNode.Id, err)
	}
}

// nodeECS returns the ECS of node. It uses the instance ID from node.Spec.ProviderID,
// which identifies the VM unambiguously (EcsClient.Get returns NotFound for DELETED
// instances). Only nodes without a provider ID are looked up by name: GetByNodeName
// searches by private IP or name without filtering DELETED servers, so a reused private
// IP can match another VM.
func (s *SecurityGroupListener) nodeECS(node *v1.Node) (*ecsmodel.ServerDetail, error) {
	if node.Spec.ProviderID == "" {
		return s.ecsClient.GetByNodeName(node.Name)
	}
	instanceID, err := parseInstanceID(node.Spec.ProviderID)
	if err != nil {
		return nil, err
	}
	return s.ecsClient.Get(instanceID)
}

// nodeFromObj returns the Node carried by a Node informer event object. It unwraps
// cache.DeletedFinalStateUnknown tombstones, which DeleteFunc receives when the watch
// missed the deletion, and reports false for other objects, including nil and typed-nil
// Nodes.
func nodeFromObj(obj interface{}) (*v1.Node, bool) {
	if tombstone, isTombstone := obj.(cache.DeletedFinalStateUnknown); isTombstone {
		obj = tombstone.Obj
	}
	node, ok := obj.(*v1.Node)
	if !ok || node == nil {
		return nil, false
	}
	return node, true
}

// nodeListWatch returns the ListWatch of the Node informer. Like endpointSliceListWatch
// it passes the options, including the ResourceVersion, through unchanged.
func nodeListWatch(client corev1.NodesGetter) *cache.ListWatch {
	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			return client.Nodes().List(ctx, options)
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			return client.Nodes().Watch(ctx, options)
		},
	}
}

// stopSecurityGroupListener stops the Node informer. Closing stopChannel (instead of
// sending one value, which only one of the informer's goroutines receives) stops it
// completely; it may be called several times.
func (s *SecurityGroupListener) stopSecurityGroupListener() {
	s.stopOnce.Do(func() {
		klog.Warningf("Stop listening to Security Group")
		close(s.stopChannel)
	})
}
