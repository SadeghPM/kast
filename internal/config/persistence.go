package config

import (
	"fmt"
	"slices"

	"gopkg.in/yaml.v3"
)

// encodeApps updates the app list in the on-disk document. Keep unrelated
// settings, comments, and unknown fields from the operator's original file.
func encodeApps(data []byte, previous, next []AppConfig) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) == 0 || doc.Content[0].Tag == "!!null" {
		doc = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode, Tag: "!!map"}}}
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("config must be a YAML mapping")
	}

	apps := mappingValue(root, "apps")
	if apps == nil || apps.Tag == "!!null" {
		apps = putMappingValue(root, "apps", yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"})
	}
	if apps.Kind != yaml.SequenceNode || len(apps.Content) != len(previous) {
		return nil, fmt.Errorf("dashboard edits require apps to be a YAML sequence")
	}

	previousIndex := make(map[string]int, len(previous))
	for i, app := range previous {
		previousIndex[app.AppID] = i
	}

	items := make([]*yaml.Node, 0, len(next))
	for _, app := range next {
		index, exists := previousIndex[app.AppID]
		if !exists {
			var node yaml.Node
			if err := node.Encode(app); err != nil {
				return nil, err
			}
			items = append(items, &node)
			continue
		}

		item := apps.Content[index]
		if err := updateAppNode(item, previous[index], app); err != nil {
			return nil, fmt.Errorf("app %q: %w", app.AppID, err)
		}
		items = append(items, item)
	}
	apps.Content = items
	return yaml.Marshal(&doc)
}

func updateAppNode(item *yaml.Node, previous, next AppConfig) error {
	settings := []struct {
		key     string
		value   any
		changed bool
	}{
		{"allowed_origins", next.AllowedOrigins, !slices.Equal(previous.AllowedOrigins, next.AllowedOrigins)},
		{"webhooks", next.Webhooks, !slices.Equal(previous.Webhooks, next.Webhooks)},
		{"subscription_count", next.SubscriptionCount, previous.SubscriptionCount != next.SubscriptionCount},
		{"max_connections", next.MaxConnections, previous.MaxConnections != next.MaxConnections},
	}
	for _, setting := range settings {
		if !setting.changed {
			continue
		}
		if item.Kind != yaml.MappingNode {
			return fmt.Errorf("editable app must be a YAML mapping")
		}
		var value yaml.Node
		if err := value.Encode(setting.value); err != nil {
			return err
		}
		putMappingValue(item, setting.key, value)
	}
	return nil
}

func mappingValue(mapping *yaml.Node, key string) *yaml.Node {
	for i := 0; i < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

func putMappingValue(mapping *yaml.Node, key string, value yaml.Node) *yaml.Node {
	if old := mappingValue(mapping, key); old != nil {
		value.HeadComment = old.HeadComment
		value.LineComment = old.LineComment
		value.FootComment = old.FootComment
		value.Anchor = old.Anchor
		*old = value
		return old
	}
	mapping.Content = append(mapping.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, &value)
	return &value
}
