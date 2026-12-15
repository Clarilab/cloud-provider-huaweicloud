package huaweicloud

import (
	"testing"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestServiceNameFromSlice(t *testing.T) {
	tests := []struct {
		name   string
		slice  *discoveryv1.EndpointSlice
		want   string
		wantOK bool
	}{
		{
			name: "slice with service-name label",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-abcde",
					Namespace: "default",
					Labels: map[string]string{
						discoveryv1.LabelServiceName: "example-svc",
					},
				},
			},
			want:   "example-svc",
			wantOK: true,
		},
		{
			name: "slice without labels is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-fghij",
					Namespace: "default",
				},
			},
			want:   "",
			wantOK: false,
		},
		{
			name: "slice with empty service-name label is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-klmno",
					Namespace: "default",
					Labels: map[string]string{
						discoveryv1.LabelServiceName: "",
					},
				},
			},
			want:   "",
			wantOK: false,
		},
		{
			name: "slice with other labels but no service-name is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-pqrst",
					Namespace: "default",
					Labels: map[string]string{
						"example.io/other": "value",
					},
				},
			},
			want:   "",
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := serviceNameFromSlice(tt.slice)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("serviceNameFromSlice() = %q, %v; want %q, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}
