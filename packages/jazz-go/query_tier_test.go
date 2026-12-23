package jazz

import (
	"encoding/json"
	"testing"
)

func TestDerivedQueriesPreserveReadTier(t *testing.T) {
	// Both one-shot reads and subscriptions put the tier outside the query JSON.
	// Deriving a query must behave the same whether Tier is set before or after.
	type query interface {
		args() map[string]any
		subscription() any
	}
	for _, tier := range []ReadTier{ReadRemote, ReadLocal, ReadLocalFirst} {
		base := NewQuery[incTask]("tasks")
		withTier := base.Tier(tier)
		title := NewColumn[incTask, string]("title")
		show := NewRelation[incTask, incShow]("show")
		project := NewRelation[incShow, incTask]("task")
		parent := NewRelation[incTask, incTask]("parent")
		cases := []struct {
			name          string
			before, after query
		}{
			{"select", Select[taskTitle](withTier, title), Select[taskTitle](base, title).Tier(tier)},
			{"hop", HopTo(withTier, show), HopTo(base, show).Tier(tier)},
			{"chained hop", HopTo(HopTo(withTier, show), project), HopTo(HopTo(base, show), project).Tier(tier)},
			{"gather", Gather(withTier, parent, 2), Gather(base, parent, 2).Tier(tier)},
			{"history", History(withTier), History(base).Tier(tier)},
			{"include deleted", IncludeDeleted(withTier), IncludeDeleted(base).Tier(tier)},
		}
		for _, c := range cases {
			t.Run(string(tier)+"/"+c.name, func(t *testing.T) {
				for _, messages := range [][2]any{{c.before.args(), c.after.args()}, {c.before.subscription(), c.after.subscription()}} {
					got, err := json.Marshal(messages[0])
					if err != nil {
						t.Fatal(err)
					}
					want, err := json.Marshal(messages[1])
					if err != nil || string(got) != string(want) {
						t.Fatalf("got %s, want %s (%v)", got, want, err)
					}
				}
			})
		}
		if _, ok := base.args()["tier"]; ok {
			t.Fatal("deriving a query changed its unconfigured source")
		}
	}
}
