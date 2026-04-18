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
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/livekit/storage"
)

// s3V1Storage implements storage.Storage interface using AWS SDK Go v1
// This is a workaround for S3-compatible services that don't support AWS SDK Go v2's
// SHA256 payload signing (like VNG Cloud vStorage)
type s3V1Storage struct {
	conf   *storage.S3Config
	client *s3.S3
}

func NewS3V1(conf *storage.S3Config) (storage.Storage, error) {
	awsConfig := &aws.Config{
		Region:           aws.String(conf.Region),
		Credentials:      credentials.NewStaticCredentials(conf.AccessKey, conf.Secret, conf.SessionToken),
		S3ForcePathStyle: aws.Bool(conf.ForcePathStyle),
	}

	if conf.Endpoint != "" {
		awsConfig.Endpoint = aws.String(conf.Endpoint)
	}

	sess, err := session.NewSession(awsConfig)
	if err != nil {
		return nil, err
	}

	return &s3V1Storage{
		conf:   conf,
		client: s3.New(sess),
	}, nil
}

// parseACLV1 extracts ACL from metadata map and returns the corresponding ACL string for SDK v1
func parseACLV1(metadata map[string]string) *string {
	if metadata == nil {
		return nil
	}

	aclValue, ok := metadata["x-amz-acl"]
	if !ok {
		return nil
	}

	// Validate the ACL value
	switch aclValue {
	case "private", "public-read", "public-read-write", "authenticated-read",
		"aws-exec-read", "bucket-owner-read", "bucket-owner-full-control":
		return aws.String(aclValue)
	default:
		return nil
	}
}

func (s *s3V1Storage) UploadFile(localFilepath, storageFilepath, contentType string) (string, int64, error) {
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
	if acl := parseACLV1(s.conf.Metadata); acl != nil {
		input.ACL = acl
	}

	// Add metadata if configured (excluding x-amz-acl as it's now in ACL field)
	if len(s.conf.Metadata) > 0 {
		metadata := make(map[string]*string)
		for k, v := range s.conf.Metadata {
			if k != "x-amz-acl" {
				metadata[k] = aws.String(v)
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

	_, err = s.client.PutObject(input)
	if err != nil {
		return "", 0, err
	}

	// Construct the URL
	location := fmt.Sprintf("%s/%s/%s", s.conf.Endpoint, s.conf.Bucket, storageFilepath)

	return location, stat.Size(), nil
}

func (s *s3V1Storage) GeneratePresignedUrl(storageFilepath string, expiration time.Duration) (string, error) {
	req, _ := s.client.GetObjectRequest(&s3.GetObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	})

	urlStr, err := req.Presign(expiration)
	if err != nil {
		return "", err
	}

	return urlStr, nil
}

func (s *s3V1Storage) UploadData(data []byte, storageFilepath, contentType string) (string, int64, error) {
	input := &s3.PutObjectInput{
		Bucket:      aws.String(s.conf.Bucket),
		Key:         aws.String(storageFilepath),
		Body:        aws.ReadSeekCloser(bytes.NewReader(data)),
		ContentType: aws.String(contentType),
	}

	// Check for ACL in metadata and set it
	if acl := parseACLV1(s.conf.Metadata); acl != nil {
		input.ACL = acl
	}

	// Add metadata if configured (excluding x-amz-acl as it's now in ACL field)
	if len(s.conf.Metadata) > 0 {
		metadata := make(map[string]*string)
		for k, v := range s.conf.Metadata {
			if k != "x-amz-acl" {
				metadata[k] = aws.String(v)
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

	_, err := s.client.PutObject(input)
	if err != nil {
		return "", 0, err
	}

	// Construct the URL
	location := fmt.Sprintf("%s/%s/%s", s.conf.Endpoint, s.conf.Bucket, storageFilepath)

	return location, int64(len(data)), nil
}

func (s *s3V1Storage) DownloadData(storageFilepath string) ([]byte, error) {
	result, err := s.client.GetObject(&s3.GetObjectInput{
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

func (s *s3V1Storage) DownloadFile(filepath, storageFilepath string) (int64, error) {
	result, err := s.client.GetObject(&s3.GetObjectInput{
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

	n, err := file.ReadFrom(result.Body)
	if err != nil {
		return 0, err
	}

	return n, nil
}

func (s *s3V1Storage) Delete(storageFilepath string) error {
	_, err := s.client.DeleteObject(&s3.DeleteObjectInput{
		Bucket: aws.String(s.conf.Bucket),
		Key:    aws.String(storageFilepath),
	})
	return err
}
