package health_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/baseveo/baseveo-realtime/internal/health"
)

func TestHandlerReportsServiceAsHealthy(t *testing.T) {
	tests := []struct {
		name         string
		serviceName  string
		expectedBody string
	}{
		{name: "this service", serviceName: "realtime", expectedBody: `{"service":"realtime","status":"ok","version":"v1.2.3"}`},
		{name: "any other service name", serviceName: "other", expectedBody: `{"service":"other","status":"ok","version":"v1.2.3"}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)

			health.NewHandler(test.serviceName, "v1.2.3").ServeHTTP(recorder, request)

			assert.Equal(t, http.StatusOK, recorder.Code)
			assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
			assert.JSONEq(t, test.expectedBody, recorder.Body.String())
		})
	}
}
