package svc

func endPresence(p *presence, reason string) {
	if p != nil {
		p.reason = reason
		close(p.ended)
	}
}

// RegisterInstance records a supervisor-authorized launch and, once ready,
// makes it the destination for new streams.
func (r *Registry) RegisterInstance(id, instance string, current, requirePresence bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.locals[id]
	if l == nil || l.child != nil {
		return false
	}
	if !l.managed {
		l.managed = true
		l.instances = map[string]*presence{}
		endPresence(l.pres, "replaced")
		l.pres = nil
	}
	p, exists := l.instances[instance]
	if !exists {
		l.instances[instance] = nil
	}
	if current && l.current != instance {
		l.current = instance
		l.requirePresence = requirePresence
		l.noIn = false
		r.bump(true)
	}
	return p != nil
}

func (r *Registry) ForgetInstance(id, instance string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.locals[id]
	if l == nil || !l.managed {
		return
	}
	endPresence(l.instances[instance], "shutdown")
	delete(l.instances, instance)
	if l.current == instance {
		l.current = ""
		r.bump(true)
	}
}

func (l *local) requestInstance(header string) (string, bool) {
	if !l.managed {
		return "", header == "" || header == Instance
	}
	if header != "" {
		_, ok := l.instances[header]
		return header, ok
	}
	if len(l.instances) == 1 {
		for id := range l.instances {
			return id, true
		}
	}
	return "", false
}

func (l *local) activePresence() *presence {
	if l.managed {
		return l.instances[l.current]
	}
	return l.pres
}
