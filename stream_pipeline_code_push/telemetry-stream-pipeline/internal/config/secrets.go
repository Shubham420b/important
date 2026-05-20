package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/goccy/go-json"
)

// LoadSecretsIntoEnv fetches a JSON-encoded secret from AWS Secrets
// Manager and exports each top-level key as an environment variable so
// the rest of the config loader (which reads via os.Getenv) sees them.
//
// Behavior:
//   - When ENV=local: this function is a no-op; the operator is
//     expected to populate env directly (e.g. via .env in dev).
//   - Otherwise: AWS_SECRETS_NAME must be set; the named secret must
//     contain a JSON object whose values are strings.
//
// Existing env vars take precedence over secret values, so deployments
// can override individual keys without rebuilding the secret blob.
func LoadSecretsIntoEnv(ctx context.Context) error {
	env := strings.ToLower(os.Getenv("ENV"))
	if env == "" || env == "local" {
		return nil
	}

	secretName := os.Getenv("AWS_SECRETS_NAME")
	if secretName == "" {
		return errors.New("config: AWS_SECRETS_NAME is required when ENV != local")
	}

	region := os.Getenv("REGION")
	if region == "" {
		region = os.Getenv("AWS_REGION")
	}

	loadOpts := []func(*awsconfig.LoadOptions) error{}
	if region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return fmt.Errorf("config: load AWS config: %w", err)
	}

	client := secretsmanager.NewFromConfig(awsCfg)
	out, err := client.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{
		SecretId: aws.String(secretName),
	})
	if err != nil {
		return fmt.Errorf("config: GetSecretValue %q: %w", secretName, err)
	}

	if out.SecretString == nil {
		return fmt.Errorf("config: secret %q has no SecretString", secretName)
	}

	values := map[string]any{}
	if err := json.Unmarshal([]byte(*out.SecretString), &values); err != nil {
		return fmt.Errorf("config: parse secret JSON: %w", err)
	}

	for k, v := range values {
		// Process env wins over secret values.
		if _, present := os.LookupEnv(k); present {
			continue
		}
		s, ok := v.(string)
		if !ok {
			// Coerce non-string scalars to their string form; reject objects.
			switch t := v.(type) {
			case bool, float64, int, int64:
				s = fmt.Sprintf("%v", t)
			default:
				return fmt.Errorf("config: secret key %q has non-scalar type %T", k, v)
			}
		}
		if err := os.Setenv(k, s); err != nil {
			return fmt.Errorf("config: set env %q: %w", k, err)
		}
	}
	return nil
}
