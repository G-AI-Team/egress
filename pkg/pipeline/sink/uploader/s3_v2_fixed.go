// Copyright 2023 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package uploader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/livekit/storage"
)

// s3V2FixedStorage implements storage.Storage interface using AWS SDK Go v2
// with proper configuration for S3-compatible services that don't support
// the newer checksum features (like VNG Cloud vStorage)
type s3V2FixedStorage struct {
	conf   *storage.S3Config
	client *s3.Client
}

func NewS3V2Fixed(conf *storage.S3Config) (storage.Storage, error) {
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(conf.Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			conf.AccessKey,
			conf.Secret,
			conf.SessionToken,
		)),
	)
	if err != nil {
		return nil, err
	}

	// Create S3 client with proper configuration for S3-compatible services
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if conf.Endpoint != "" {
			o.BaseEndpoint = aws.String(conf.Endpoint)
		}
		o.UsePathStyle = conf.ForcePathStyle
		// Disable automatic checksum calculation to fix compatibility issues
		// with S3-compatible services that don't support AWS's newer checksum features
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})

	return &s3V2FixedStorage{
		conf:   conf,
		client: client,
	}, nil
}

// parseACL extracts ACL from metadata map and returns the corresponding ObjectCannedACL type
func parseACL(metadata map[string]string) types.ObjectCannedACL {
	if metadata == nil {
		return ""
	}

	aclValue, ok := metadata["x-amz-acl"]
	if !ok {
		return ""
	}

	switch aclValue {
	case "private":
		return types.ObjectCannedACLPrivate
	case "public-read":
		return types.ObjectCannedACLPublicRead
	case "public-read-write":
		return types.ObjectCannedACLPublicReadWrite
	case "authenticated-read":
		return types.ObjectCannedACLAuthenticatedRead
	case "aws-exec-read":
		return types.ObjectCannedACLAwsExecRead
	case "bucket-owner-read":
		return types.ObjectCannedACLBucketOwnerRead
	case "bucket-owner-full-control":
		return types.ObjectCannedACLBucketOwnerFullControl
	default:
		return ""
	}
}

func (s *s3V2FixedStorage) UploadFile(localFilepath, storageFilepath, contentType string) (string, int64, error) {
	file, err := os.Open(localFilepath)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		return "", 0, err
	}

	input := &s3.PutObjectInput{
		Bucket:      aws.String(s.conf.Bucket),
		Key:         aws.String(storageFilepath),
		Body:        file,
		ContentType: aws.String(contentType),
	}

	// Check for ACL in metadata and set it
	if acl := parseACL(s.conf.Metadata); acl != "" {
		input.ACL = acl
	}

	// Add metadata if configured (excluding x-amz-acl as it's now in ACL field)
	if len(s.conf.Metadata) > 0 {
		metadata := make(map[string]string)
		for k, v := range s.conf.Metadata {
			if k != "x-amz-acl" {
				metadata[k] = v
			}
		}
		if len(metadata) > 0 {
			input.Metadata = metadata
		}
	}

	// Add tagging if configured
	if s.conf.Tagging != "" {
		input.Tagging = aws.String(s.conf.Tagging)
	}

	// Add content disposition if configured
	if s.conf.ContentDisposition != "" {
		input.ContentDisposition = aws.String(s.conf.ContentDisposition)
	}

	_, err = s.client.PutObject(context.Background(), input)
	if err != nil {
		return "", 0, err
	}

	// Construct the URL
	location := fmt.Sprintf("%s/%s/%s", s.conf.Endpoint, s.conf.Bucket, storageFilepath)

	return location, stat.Size(), nil
}

func (s *s3V2FixedStorage) UploadData(data []byte, storageFilepath, contentType string) (string, int64, error) {
	input := &s3.PutObjectInput{
		Bucket:      aws.String(s.conf.Bucket),
		Key:         aws.String(storageFilepath),
		Body:        bytes.NewReader(data),
		ContentType: aws.String(contentType),
	}

	// Check for ACL in metadata and set it
	if acl := parseACL(s.conf.Metadata); acl != "" {
		input.ACL = acl
	}

	// Add metadata if configured (excluding x-amz-acl as it's now in ACL field)
	if len(s.conf.Metadata) > 0 {
		metadata := make(map[string]string)
		for k, v := range s.conf.Metadata {
			if k != "x-amz-acl" {
				metadata[k] = v
			}
		}
		if len(metadata) > 0 {
			input.Metadata = metadata
		}
	}

	// Add tagging if configured
	if s.conf.Tagging != "" {
		input.Tagging = aws.String(s.conf.Tagging)
	}

	// Add content disposition if configured
	if s.conf.ContentDisposition != "" {
		input.ContentDisposition = aws.String(s.conf.ContentDisposition)
	}

	_, err := s.client.PutObject(context.Background(), input)
	if err != nil {
		return "", 0, err
	}

	// Construct the URL
	location := fmt.Sprintf("%s/%s/%s", s.conf.Endpoint, s.conf.Bucket, storageFilepath)

	return location, int64(len(data)), nil
}

func (s *s3V2FixedStorage) GeneratePresignedUrl(storageFilepath string, expiration time.Duration) (string, error) {
	presignClient := s3.NewPresignClient(s.client)

	req, err := presignClient.PresignGetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	}, func(opts *s3.PresignOptions) {
		opts.Expires = expiration
	})
	if err != nil {
		return "", err
	}

	return req.URL, nil
}

func (s *s3V2FixedStorage) DownloadData(storageFilepath string) ([]byte, error) {
	result, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	})
	if err != nil {
		return nil, err
	}
	defer result.Body.Close()

	data, err := io.ReadAll(result.Body)
	if err != nil {
		return nil, err
	}

	return data, nil
}

func (s *s3V2FixedStorage) DownloadFile(filepath, storageFilepath string) (int64, error) {
	result, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	})
	if err != nil {
		return 0, err
	}
	defer result.Body.Close()

	file, err := os.Create(filepath)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	n, err := io.Copy(file, result.Body)
	if err != nil {
		return 0, err
	}

	return n, nil
}

func (s *s3V2FixedStorage) Delete(storageFilepath string) error {
	_, err := s.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	})
	return err
}
