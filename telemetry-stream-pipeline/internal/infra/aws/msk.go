// Package aws provides thin wrappers around AWS SDK calls used at
// startup. Today: MSK bootstrap-broker resolution. The Secrets
// Manager loader lives in internal/config because it must run
// before the rest of config is parsed.
package aws

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
)

// ResolveMSKBrokers calls GetBootstrapBrokers on the cluster ARN and
// returns the comma-separated broker list suitable for librdkafka's
// bootstrap.servers.
//
// Selection order:
//
//  1. BootstrapBrokerStringPublicSaslIam (when configured)
//  2. BootstrapBrokerStringSaslIam       (private subnet IAM)
//  3. BootstrapBrokerStringTls           (default for production)
//  4. BootstrapBrokerStringPublicTls
//  5. BootstrapBrokerString              (plaintext fallback)
//
// Returns an error when none of the above are populated; the cluster
// is misconfigured in that case and we want to fail fast.
func ResolveMSKBrokers(ctx context.Context, region, clusterARN string) (string, error) {
	if clusterARN == "" {
		return "", errors.New("aws/msk: empty cluster ARN")
	}
	if region == "" {
		return "", errors.New("aws/msk: empty region")
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return "", fmt.Errorf("aws/msk: load config: %w", err)
	}

	out, err := kafka.NewFromConfig(cfg).GetBootstrapBrokers(ctx, &kafka.GetBootstrapBrokersInput{
		ClusterArn: aws.String(clusterARN),
	})
	if err != nil {
		return "", fmt.Errorf("aws/msk: GetBootstrapBrokers: %w", err)
	}

	if v := aws.ToString(out.BootstrapBrokerStringPublicSaslIam); v != "" {
		return v, nil
	}
	if v := aws.ToString(out.BootstrapBrokerStringSaslIam); v != "" {
		return v, nil
	}
	if v := aws.ToString(out.BootstrapBrokerStringTls); v != "" {
		return v, nil
	}
	if v := aws.ToString(out.BootstrapBrokerStringPublicTls); v != "" {
		return v, nil
	}
	if v := aws.ToString(out.BootstrapBrokerString); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("aws/msk: cluster %s returned no broker strings", clusterARN)
}
