package main

import (
	"context"
	"fmt"
	"net/url"
)

type boardColumn struct {
	Slug  string `json:"slug"`
	Tasks []card `json:"tasks"`
}

type board struct {
	Data struct {
		ID, WorkspaceID string
		Columns         []boardColumn
	}
	Pagination *struct{ Page, TotalPages, Total int }
}

// Kaneo paginates tasks across the whole project, including Done. Scheduler
// decisions and prerequisite lookups need the same complete set of columns.
func (d *projectDispatcher) projectBoard(ctx context.Context) (board, error) {
	var result board
	columns := map[string]int{}
	for page := 1; ; page++ {
		var b board
		path := fmt.Sprintf("/task/tasks/%s?page=%d&limit=100&sortBy=number&sortOrder=asc", url.PathEscape(d.project), page)
		if err := d.kaneo(ctx, path, &b); err != nil {
			return board{}, err
		}
		if err := d.flow.validateBoard(b); err != nil {
			return board{}, err
		}
		if b.Data.ID != "" && b.Data.ID != d.project {
			return board{}, fmt.Errorf("unexpected board project %q", b.Data.ID)
		}
		if page == 1 {
			result = b
			for i, c := range b.Data.Columns {
				columns[c.Slug] = i
			}
			// Older unpaginated boards return every card in one response.
			if b.Pagination == nil {
				return result, nil
			}
		} else {
			if result.Data.WorkspaceID != b.Data.WorkspaceID || result.Data.ID != b.Data.ID || len(b.Data.Columns) != len(columns) {
				return board{}, fmt.Errorf("board changed during pagination")
			}
			for _, c := range b.Data.Columns {
				i, ok := columns[c.Slug]
				if !ok {
					return board{}, fmt.Errorf("board columns changed during pagination")
				}
				result.Data.Columns[i].Tasks = append(result.Data.Columns[i].Tasks, c.Tasks...)
			}
		}
		if b.Pagination == nil || b.Pagination.Page != page || b.Pagination.Total != result.Pagination.Total || b.Pagination.TotalPages != result.Pagination.TotalPages || b.Pagination.TotalPages < page {
			return board{}, fmt.Errorf("invalid or changed board pagination on page %d", page)
		}
		if page == b.Pagination.TotalPages {
			return result, nil
		}
	}
}
