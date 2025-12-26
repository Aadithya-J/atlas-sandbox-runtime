package api

type SandboxRequest struct {
	ID         string            `json:"id"`
	Image      string            `json:"image"`
	AuthConfig *AuthConfig       `json:"auth_config,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
}

type AuthConfig struct {
	Enabled   bool   `json:"enabled"`
	VerifyURL string `json:"verify_url"`
}

type PortRequest struct {
	Port   int  `json:"port"`
	Public bool `json:"public"`
}

type ExecRequest struct {
	Command []string `json:"command"`
}

type JobRequest struct {
	Name    string   `json:"name"`
	Image   string   `json:"image"`
	Command []string `json:"command,omitempty"`
	Args    []string `json:"args,omitempty"`
	Code    string   `json:"code,omitempty"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}
