package main

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
)

const streamMaxValueBytes = 10 << 20 // like ParseMultipartForm: non-file fields share 10 MB

// streamResumableChunk reads a Content-Range chunk's multipart body part by part. The file part is
// written straight into the upload's temp file when the form fields it depends on (parent_dir,
// relative_path) came before it, which is how browsers (resumable.js), the Seafile clients and
// Python requests send them; otherwise it is spilled to a temp file first, as upstream does.
// Afterwards r.Form, r.PostForm and r.MultipartForm hold the fields, so the caller's FormValue calls
// work unchanged. streamed is false when the body is not multipart (the caller then takes its
// upstream path, which rejects it).
func streamResumableChunk(r *http.Request, fsm *recvData) (streamed bool, appErr *appError) {
	mr, err := r.MultipartReader()
	if err != nil {
		return false, nil
	}
	values := url.Values{}
	valueBytes := 0
	fileSeen := false
	var spill *os.File
	defer func() {
		if spill != nil {
			spill.Close()
			os.Remove(spill.Name())
		}
	}()

	writeChunk := func(src io.Reader) *appError {
		replaceStr := values.Get("replace")
		if replaceStr != "" {
			replace, err := strconv.ParseInt(replaceStr, 10, 64)
			if err != nil || (replace != 0 && replace != 1) {
				return &appError{nil, "Invalid argument replace.\n", http.StatusBadRequest}
			}
		}
		parentDir := normalizeUTF8Path(values.Get("parent_dir"))
		if parentDir == "" {
			return &appError{nil, "No parent_dir given.\n", http.StatusBadRequest}
		}
		relativePath := normalizeUTF8Path(values.Get("relative_path"))
		if relativePath != "" && relativePath[0] == '/' {
			return &appError{nil, "Invalid relative path", http.StatusBadRequest}
		}
		if parentDir[0] != '/' {
			return &appError{nil, "Invalid parent dir", http.StatusBadRequest}
		}
		newParentDir := filepath.Join("/", parentDir, relativePath)
		return writeChunkToTmpFile(r, fsm, values.Get, fsm.repoID, newParentDir, src)
	}

	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return true, &appError{nil, "", http.StatusBadRequest}
		}
		name := part.FormName()
		if name == "" {
			part.Close()
			continue
		}
		if part.FileName() == "" && name != "file" {
			var b bytes.Buffer
			n, err := io.Copy(&b, io.LimitReader(part, int64(streamMaxValueBytes-valueBytes)+1))
			part.Close()
			if err != nil {
				return true, &appError{nil, "", http.StatusBadRequest}
			}
			valueBytes += int(n)
			if valueBytes > streamMaxValueBytes {
				return true, &appError{nil, "", http.StatusBadRequest}
			}
			values.Add(name, b.String())
			continue
		}
		if name != "file" {
			// other file fields: upstream ignores them; drain
			io.Copy(io.Discard, part)
			part.Close()
			continue
		}
		if fileSeen {
			part.Close()
			return true, &appError{nil, "More files in one request", http.StatusBadRequest}
		}
		fileSeen = true
		if values.Get("parent_dir") != "" {
			appErr := writeChunk(part)
			part.Close()
			if appErr != nil {
				return true, appErr
			}
			continue
		}
		spill, err = os.CreateTemp("", "seafile-chunk-")
		if err == nil {
			_, err = io.Copy(spill, part)
		}
		part.Close()
		if err != nil {
			return true, &appError{err, "Internal error.\n", http.StatusInternalServerError}
		}
	}
	if !fileSeen {
		return true, &appError{nil, "No file in multipart form.\n", http.StatusBadRequest}
	}
	if spill != nil {
		if _, err := spill.Seek(0, io.SeekStart); err != nil {
			return true, &appError{err, "Internal error.\n", http.StatusInternalServerError}
		}
		if appErr := writeChunk(spill); appErr != nil {
			return true, appErr
		}
	}

	form := url.Values{}
	for k, v := range values {
		form[k] = append(form[k], v...)
	}
	for k, v := range r.URL.Query() {
		form[k] = append(form[k], v...)
	}
	r.Form = form
	r.PostForm = values
	r.MultipartForm = &multipart.Form{Value: values, File: map[string][]*multipart.FileHeader{}}
	return true, nil
}
