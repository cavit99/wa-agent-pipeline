package paths

import (
	"path/filepath"
	"testing"
)

func TestRootDefaultsToHomeWhatsappPipeline(t *testing.T) {
	t.Setenv(EnvRoot, "")
	got := Root("/home/fixture")
	want := filepath.Join("/home/fixture", "wa-agent-pipeline")
	if got != want {
		t.Fatalf("Root() = %q, want %q", got, want)
	}
}

func TestRootUsesEnvOverride(t *testing.T) {
	t.Setenv(EnvRoot, "/opt/wa-agent-pipeline")
	if got := Root("/home/fixture"); got != "/opt/wa-agent-pipeline" {
		t.Fatalf("Root() = %q", got)
	}
}

func TestRootExpandsTildeOverride(t *testing.T) {
	t.Setenv(EnvRoot, "~/wa-agent-pipeline")
	got := Root("/home/fixture")
	want := filepath.Join("/home/fixture", "wa-agent-pipeline")
	if got != want {
		t.Fatalf("Root() = %q, want %q", got, want)
	}
}
