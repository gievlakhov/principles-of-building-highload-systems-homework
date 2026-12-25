package items

import "sync"

type Item struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type Store struct {
	mu       sync.RWMutex
	items    map[int64]Item
	next     int64
	capacity int64
}

func NewStore(capacity int64) *Store {
	if capacity <= 0 {
		panic("store capacity must be positive")
	}

	return &Store{items: make(map[int64]Item), capacity: capacity}
}

func (s *Store) Create(name string) Item {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.next++
	item := Item{ID: s.next, Name: name}
	s.items[item.ID] = item
	delete(s.items, item.ID-s.capacity)

	return item
}

func (s *Store) Get(id int64) (Item, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	item, ok := s.items[id]

	return item, ok
}

func (s *Store) Update(id int64, name string) (Item, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.items[id]; !ok {
		return Item{}, false
	}

	item := Item{ID: id, Name: name}
	s.items[id] = item

	return item, true
}
