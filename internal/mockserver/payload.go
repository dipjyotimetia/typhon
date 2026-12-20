package mockserver

import (
	"math"
	"math/rand/v2"
	"net/url"
	"strconv"
	"strings"
)

// catalog draws product descriptions whose length is a pure function of
// the seed and the product's id: lognormal, by the config's median and
// p99. The text is cut from one shared buffer, so a description costs no
// allocation.
type catalog struct {
	text string
	lens []int // by id, for the ids a listing pages through
	seed uint64
	p    Payload
}

// descriptionWords fill the description buffer.
var descriptionWords = []string{
	"sturdy", "compact", "reliable", "handmade", "durable", "light", "classic", "modern",
	"recycled", "premium", "everyday", "portable", "quiet", "bright", "soft", "solid",
	"oak", "steel", "cotton", "ceramic", "glass", "bamboo", "wool", "linen",
	"with", "for", "and", "the", "a", "of", "in", "from",
}

func newCatalog(seed uint64, p Payload) *catalog {
	c := &catalog{seed: seed, p: p}
	limit := c.limit()
	rng := rand.New(rand.NewPCG(seed, 0x5eed))
	var b strings.Builder
	b.Grow(limit + 16)
	for b.Len() < limit {
		b.WriteString(descriptionWords[rng.IntN(len(descriptionWords))])
		b.WriteByte(' ')
	}
	c.text = b.String()
	c.lens = make([]int, catalogSize+1)
	for id := 1; id <= catalogSize; id++ {
		c.lens[id] = c.draw(id)
	}
	return c
}

// limit caps a description: four times the p99, and 4 MiB.
func (c *catalog) limit() int { return min(4*c.p.DescriptionP99, 4<<20) }

func (c *catalog) draw(id int) int {
	r := rand.New(rand.NewPCG(c.seed, uint64(id)))
	sigma := 0.0
	if c.p.DescriptionP99 > c.p.DescriptionMedian {
		sigma = math.Log(float64(c.p.DescriptionP99)/float64(c.p.DescriptionMedian)) / z99
	}
	n := int(float64(c.p.DescriptionMedian) * math.Exp(sigma*r.NormFloat64()))
	return min(max(n, 1), c.limit())
}

// description is product id's description.
func (c *catalog) description(id int) string {
	n := 0
	if id >= 1 && id <= catalogSize {
		n = c.lens[id]
	} else {
		n = c.draw(id)
	}
	off := int(uint64(id)*2654435761) % (len(c.text) - n + 1)
	return c.text[off : off+n]
}

// product is product id, with a drawn description when the config sizes
// them.
func (s *Server) product(id int) product {
	p := productByID(id)
	if s.catalog != nil {
		p.Description = s.catalog.description(id)
	}
	return p
}

// productPage is one page of a listing. Without a term it pages through
// the catalogue, wrapping past its end as before; with one, through the
// products whose category contains the term, and total is their number.
func (s *Server) productPage(page, per int, term string) (items []product, total int) {
	items = make([]product, 0, per)
	if term == "" {
		for i := range per {
			items = append(items, s.product(((page-1)*per+i)%catalogSize+1))
		}
		return items, catalogSize
	}
	match := make([]bool, len(categories))
	for i, c := range categories {
		match[i] = strings.Contains(c, term)
	}
	from := (page - 1) * per
	for id := 1; id <= catalogSize; id++ {
		if !match[id%len(categories)] {
			continue
		}
		if total >= from && total < from+per {
			items = append(items, s.product(id))
		}
		total++
	}
	return items, total
}

// nextPage is the link to the page after page, or "" on the last.
func nextPage(page, per, total int, term string) string {
	if page*per >= total {
		return ""
	}
	b := make([]byte, 0, 64)
	b = append(b, "/api/products?page="...)
	b = strconv.AppendInt(b, int64(page+1), 10)
	b = append(b, "&per_page="...)
	b = strconv.AppendInt(b, int64(per), 10)
	if term != "" {
		b = append(b, "&q="...)
		b = append(b, url.QueryEscape(term)...)
	}
	return string(b)
}
