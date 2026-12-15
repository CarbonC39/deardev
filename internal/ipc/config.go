package ipc

import (
	"context"
	"net/http"
	"net/url"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
)

type ConfigShowResponse struct {
	Entries           []config.ConfigEntry `json:"entries"`
	OperationSettings *OperationSettings   `json:"operation_settings,omitempty"`
}

// OperationSettings contains the effective settings needed by issue new and doc pull.
type OperationSettings struct {
	Docs         config.DocsConfig   `json:"docs"`
	Repos        []config.RepoConfig `json:"repos"`
	TriggerLabel string              `json:"trigger_label"`
}

type ConfigKeyRequest struct {
	Key string `json:"key"`
}

type ConfigSetRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type RepoEntry struct {
	DefaultBase    string `json:"default_base"`
	Alias          string `json:"alias"`
	Name           string `json:"name"`
	LocalPath      string `json:"local_path"`
	DefaultAgent   string `json:"default_agent"`
	PromptTemplate string `json:"prompt_template"`
	Source         string `json:"source"`
}

type RepoListResponse struct {
	Repos []RepoEntry `json:"repos"`
}

type RepoFields = config.RepoPatch

type RepoAddRequest struct {
	Name string `json:"name"`
	RepoFields
}

type RepoSetRequest struct {
	Target string `json:"target"`
	RepoFields
}

type RepoTargetRequest struct {
	Target string `json:"target"`
}

type ConfigHandler interface {
	ConfigShow(ctx context.Context, onlyOverrides bool) (*ConfigShowResponse, error)
	ConfigGet(ctx context.Context, key string) (*config.ConfigEntry, error)
	ConfigSet(ctx context.Context, req ConfigSetRequest) (*ActionResponse, error)
	ConfigUnset(ctx context.Context, req ConfigKeyRequest) (*ActionResponse, error)
	ConfigReload(ctx context.Context) (*ActionResponse, error)
	RepoList(ctx context.Context) (*RepoListResponse, error)
	RepoAdd(ctx context.Context, req RepoAddRequest) (*ActionResponse, error)
	RepoSet(ctx context.Context, req RepoSetRequest) (*ActionResponse, error)
	RepoRemove(ctx context.Context, req RepoTargetRequest) (*ActionResponse, error)
	RepoReset(ctx context.Context, req RepoTargetRequest) (*ActionResponse, error)
}

func (s *Server) configRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.handler.ConfigShow(r.Context(), r.URL.Query().Get("overrides") == "1")
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("GET /config/get", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.handler.ConfigGet(r.Context(), r.URL.Query().Get("key"))
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("POST /config/set", jsonAction(s.handler.ConfigSet))
	mux.HandleFunc("POST /config/unset", jsonAction(s.handler.ConfigUnset))
	mux.HandleFunc("POST /config/reload", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.handler.ConfigReload(r.Context())
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("GET /repos", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.handler.RepoList(r.Context())
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("POST /repos/add", jsonAction(s.handler.RepoAdd))
	mux.HandleFunc("POST /repos/set", jsonAction(s.handler.RepoSet))
	mux.HandleFunc("POST /repos/remove", jsonAction(s.handler.RepoRemove))
	mux.HandleFunc("POST /repos/reset", jsonAction(s.handler.RepoReset))
}

func jsonAction[T any](action func(context.Context, T) (*ActionResponse, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req T
		if err := decodeJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		resp, err := action(r.Context(), req)
		writeConfigResponse(w, resp, err)
	}
}

func writeConfigResponse(w http.ResponseWriter, resp any, err error) {
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (c *Client) ConfigShow(ctx context.Context, onlyOverrides bool) (*ConfigShowResponse, error) {
	var resp ConfigShowResponse
	path := "/config"
	if onlyOverrides {
		path += "?overrides=1"
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ConfigGet(ctx context.Context, key string) (*config.ConfigEntry, error) {
	var resp config.ConfigEntry
	if err := c.doJSON(ctx, http.MethodGet, "/config/get"+"?key="+url.QueryEscape(key), nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ConfigSet(ctx context.Context, req ConfigSetRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/config/set", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ConfigUnset(ctx context.Context, req ConfigKeyRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/config/unset", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ConfigReload(ctx context.Context) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/config/reload", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) RepoList(ctx context.Context) (*RepoListResponse, error) {
	var resp RepoListResponse
	if err := c.doJSON(ctx, http.MethodGet, "/repos", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) RepoAdd(ctx context.Context, req RepoAddRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/repos/add", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) RepoSet(ctx context.Context, req RepoSetRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/repos/set", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) RepoRemove(ctx context.Context, req RepoTargetRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/repos/remove", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) RepoReset(ctx context.Context, req RepoTargetRequest) (*ActionResponse, error) {
	var resp ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/repos/reset", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

type TemplateEntry struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Source string `json:"source"`
	Body   string `json:"body,omitempty"`
}

type TemplateListResponse struct {
	Templates []TemplateEntry `json:"templates"`
}

type TemplateSaveRequest struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	Body string `json:"body"`
}

type TemplateRemoveRequest struct {
	Name string `json:"name"`
}

type TemplateHandler interface {
	TemplateList(context.Context) (*TemplateListResponse, error)
	TemplateGet(context.Context, string) (*TemplateEntry, error)
	TemplateSave(context.Context, TemplateSaveRequest) (*ActionResponse, error)
	TemplateRemove(context.Context, TemplateRemoveRequest) (*ActionResponse, error)
}

func (s *Server) templateRoutes(mux *http.ServeMux) {
	h, ok := s.handler.(TemplateHandler)
	if !ok {
		return
	}
	mux.HandleFunc("GET /templates", func(w http.ResponseWriter, r *http.Request) {
		resp, err := h.TemplateList(r.Context())
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("GET /templates/get", func(w http.ResponseWriter, r *http.Request) {
		resp, err := h.TemplateGet(r.Context(), r.URL.Query().Get("name"))
		writeConfigResponse(w, resp, err)
	})
	mux.HandleFunc("POST /templates/save", jsonAction(h.TemplateSave))
	mux.HandleFunc("POST /templates/rm", jsonAction(h.TemplateRemove))
}

func (c *Client) TemplateList(ctx context.Context) (*TemplateListResponse, error) {
	var resp TemplateListResponse
	err := c.doJSON(ctx, http.MethodGet, "/templates", nil, &resp)
	return &resp, err
}

func (c *Client) TemplateGet(ctx context.Context, name string) (*TemplateEntry, error) {
	var resp TemplateEntry
	err := c.doJSON(ctx, http.MethodGet, "/templates/get?name="+url.QueryEscape(name), nil, &resp)
	return &resp, err
}

func (c *Client) TemplateSave(ctx context.Context, req TemplateSaveRequest) (*ActionResponse, error) {
	var resp ActionResponse
	err := c.doJSON(ctx, http.MethodPost, "/templates/save", req, &resp)
	return &resp, err
}

func (c *Client) TemplateRemove(ctx context.Context, req TemplateRemoveRequest) (*ActionResponse, error) {
	var resp ActionResponse
	err := c.doJSON(ctx, http.MethodPost, "/templates/rm", req, &resp)
	return &resp, err
}
