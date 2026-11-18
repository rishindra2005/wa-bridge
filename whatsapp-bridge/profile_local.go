package main

// Read-only info endpoints for wa-desk: GET /api/profile, /api/group and
// /api/newsletter. All are live WhatsApp queries and return 503 while
// disconnected. Nothing here sends messages or receipts.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type businessProfileJSON struct {
	Description string `json:"description"`
	Category    string `json:"category"`
	Email       string `json:"email"`
	Website     string `json:"website"`
	Address     string `json:"address"`
}

type profileJSON struct {
	JID          string               `json:"jid"`
	PushName     *string              `json:"push_name"`
	VerifiedName *string              `json:"verified_name"`
	About        *string              `json:"about"`
	AboutSetAt   *string              `json:"about_set_at"`
	PictureID    *string              `json:"picture_id"`
	Devices      int                  `json:"devices"`
	Business     *businessProfileJSON `json:"business"`
}

type groupParticipantJSON struct {
	JID          string  `json:"jid"`
	PhoneJID     *string `json:"phone_jid"`
	LID          *string `json:"lid"`
	IsAdmin      bool    `json:"is_admin"`
	IsSuperAdmin bool    `json:"is_super_admin"`
	DisplayName  *string `json:"display_name"`
}

type subGroupJSON struct {
	JID  string `json:"jid"`
	Name string `json:"name"`
}

type groupJSON struct {
	JID             string                 `json:"jid"`
	Name            string                 `json:"name"`
	Topic           string                 `json:"topic"`
	CreatedAt       *string                `json:"created_at"`
	Creator         *string                `json:"creator"`
	IsParent        bool                   `json:"is_parent"`
	LinkedParentJID *string                `json:"linked_parent_jid"`
	Announce        bool                   `json:"announce"`
	Locked          bool                   `json:"locked"`
	Participants    []groupParticipantJSON `json:"participants"`
	SubGroups       *[]subGroupJSON        `json:"sub_groups,omitempty"`
}

type newsletterJSON struct {
	JID         string  `json:"jid"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Subscribers int     `json:"subscribers"`
	Verified    bool    `json:"verified"`
	PictureID   *string `json:"picture_id"`
}

func isUserServer(s string) bool {
	return s == types.DefaultUserServer || s == types.HiddenUserServer
}

func rfc3339OrNil(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := t.UTC().Format(time.RFC3339)
	return &s
}

// liveJIDHandler factors out method check, jid parsing and the 503 check.
func liveJIDHandler(client *whatsmeow.Client, fn func(w http.ResponseWriter, ctx context.Context, jid types.JID)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid, err := parseQueryJID(r)
		if err != nil {
			writeLocalError(w, http.StatusBadRequest, err.Error())
			return
		}
		if !waClientReady(client) {
			writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), liveCallTimeout)
		defer cancel()
		fn(w, ctx, jid)
	}
}

func registerProfileEndpoints(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/profile", auth(liveJIDHandler(client, func(w http.ResponseWriter, ctx context.Context, jid types.JID) {
		if !isUserServer(jid.Server) {
			writeLocalError(w, http.StatusNotFound, "not a user jid")
			return
		}
		p, status, err := fetchProfile(ctx, client, jid)
		if err != nil {
			writeLocalError(w, status, err.Error())
			return
		}
		writeLocalJSON(w, http.StatusOK, p)
	})))

	mux.HandleFunc("/api/group", auth(liveJIDHandler(client, func(w http.ResponseWriter, ctx context.Context, jid types.JID) {
		if jid.Server != types.GroupServer {
			writeLocalError(w, http.StatusBadRequest, "not a group jid")
			return
		}
		g, status, err := fetchGroup(ctx, client, store, jid)
		if err != nil {
			writeLocalError(w, status, err.Error())
			return
		}
		writeLocalJSON(w, http.StatusOK, g)
	})))

	mux.HandleFunc("/api/newsletter", auth(liveJIDHandler(client, func(w http.ResponseWriter, ctx context.Context, jid types.JID) {
		if jid.Server != types.NewsletterServer {
			writeLocalError(w, http.StatusBadRequest, "not a newsletter jid")
			return
		}
		n, err := waGetNewsletterInfo(ctx, client, jid)
		if err != nil || n == nil {
			writeLocalError(w, statusForWAError(err), fmt.Sprintf("failed to get newsletter info: %v", err))
			return
		}
		if store != nil && store.db != nil {
			if err := upsertChatMeta(store.db, newsletterMetaRow(n), time.Now()); err != nil {
				fmt.Printf("Warning: chat_meta upsert for %s failed: %v\n", jid, err)
			}
		}
		writeLocalJSON(w, http.StatusOK, newsletterToJSON(jid, n))
	})))
}

// statusForWAError maps whatsmeow IQ errors to HTTP statuses.
func statusForWAError(err error) int {
	switch {
	case err == nil:
		return http.StatusNotFound
	case errors.Is(err, whatsmeow.ErrIQNotFound), errors.Is(err, whatsmeow.ErrGroupNotFound),
		errors.Is(err, whatsmeow.ErrNotInGroup):
		return http.StatusNotFound
	case errors.Is(err, whatsmeow.ErrIQNotAuthorized), errors.Is(err, whatsmeow.ErrIQForbidden):
		return http.StatusForbidden
	default:
		return http.StatusBadGateway
	}
}

func fetchProfile(ctx context.Context, client *whatsmeow.Client, jid types.JID) (*profileJSON, int, error) {
	// Query with the phone JID when a LID maps to one; the contacts store is
	// keyed by phone JID too.
	queryJID := jid
	if jid.Server == types.HiddenUserServer {
		if pn, err := waPNForLID(ctx, client, jid); err == nil && !pn.IsEmpty() {
			queryJID = pn.ToNonAD()
		}
	}
	infos, err := waGetUserInfo(ctx, client, []types.JID{queryJID})
	if err != nil {
		return nil, statusForWAError(err), fmt.Errorf("failed to get user info: %v", err)
	}
	info, ok := infos[queryJID]
	if !ok && len(infos) == 1 {
		for _, v := range infos {
			info, ok = v, true
		}
	}
	if !ok {
		return nil, http.StatusNotFound, errors.New("unknown user")
	}

	p := &profileJSON{JID: jid.String(), Devices: len(info.Devices)}
	if info.Status != "" {
		p.About = &info.Status
	}
	p.PictureID = nullableString(info.PictureID)
	if c, err := waGetContact(ctx, client, queryJID); err == nil {
		p.PushName = nullableString(c.PushName)
	}
	if info.VerifiedName != nil {
		if d := info.VerifiedName.Details; d != nil {
			p.VerifiedName = nullableString(d.GetVerifiedName())
		}
		if bp, err := waGetBusinessProfile(ctx, client, queryJID); err == nil && bp != nil {
			p.Business = businessToJSON(bp)
		} else if err != nil {
			fmt.Printf("Warning: business profile for %s failed: %v\n", queryJID, err)
		}
	}
	return p, http.StatusOK, nil
}

func businessToJSON(bp *types.BusinessProfile) *businessProfileJSON {
	names := make([]string, 0, len(bp.Categories))
	for _, c := range bp.Categories {
		if c.Name != "" {
			names = append(names, c.Name)
		}
	}
	// whatsmeow does not parse description/website as fields; they appear in
	// ProfileOptions only on some accounts.
	return &businessProfileJSON{
		Description: bp.ProfileOptions["description"],
		Category:    strings.Join(names, ", "),
		Email:       bp.Email,
		Website:     bp.ProfileOptions["website"],
		Address:     bp.Address,
	}
}

func fetchGroup(ctx context.Context, client *whatsmeow.Client, store *MessageStore, jid types.JID) (*groupJSON, int, error) {
	g, err := waGetGroupInfo(ctx, client, jid)
	if err != nil || g == nil {
		return nil, statusForWAError(err), fmt.Errorf("failed to get group info: %v", err)
	}
	out := groupToJSON(g)
	if g.IsParent {
		subs := []subGroupJSON{}
		targets, err := waGetSubGroups(ctx, client, jid)
		if err != nil {
			fmt.Printf("Warning: GetSubGroups for %s failed: %v\n", jid, err)
		}
		for _, t := range targets {
			if t != nil && !t.JID.IsEmpty() {
				subs = append(subs, subGroupJSON{JID: t.JID.ToNonAD().String(), Name: t.Name})
			}
		}
		out.SubGroups = &subs
	}
	if store != nil && store.db != nil {
		row := groupMetaRow(g)
		if err := upsertChatMeta(store.db, row, time.Now()); err != nil {
			fmt.Printf("Warning: chat_meta upsert for %s failed: %v\n", jid, err)
		}
		if _, err := renamePlaceholderChat(store.db, jid, row.Name); err != nil {
			fmt.Printf("Warning: chat rename for %s failed: %v\n", jid, err)
		}
	}
	return out, http.StatusOK, nil
}

func groupToJSON(g *types.GroupInfo) *groupJSON {
	creator := g.OwnerPN
	if creator.IsEmpty() {
		creator = g.OwnerJID
	}
	out := &groupJSON{
		JID:             g.JID.ToNonAD().String(),
		Name:            g.Name,
		Topic:           g.Topic,
		CreatedAt:       rfc3339OrNil(g.GroupCreated),
		Creator:         nullableJID(creator),
		IsParent:        g.IsParent,
		LinkedParentJID: nullableJID(g.LinkedParentJID),
		Announce:        g.IsAnnounce,
		Locked:          g.IsLocked,
		Participants:    make([]groupParticipantJSON, 0, len(g.Participants)),
	}
	for _, p := range g.Participants {
		out.Participants = append(out.Participants, groupParticipantJSON{
			JID:          p.JID.ToNonAD().String(),
			PhoneJID:     nullableJID(p.PhoneNumber),
			LID:          nullableJID(p.LID),
			IsAdmin:      p.IsAdmin,
			IsSuperAdmin: p.IsSuperAdmin,
			DisplayName:  nullableString(p.DisplayName),
		})
	}
	return out
}

func newsletterPictureID(n *types.NewsletterMetadata) string {
	if n.ThreadMeta.Picture != nil && n.ThreadMeta.Picture.ID != "" {
		return n.ThreadMeta.Picture.ID
	}
	return n.ThreadMeta.Preview.ID
}

func newsletterToJSON(jid types.JID, n *types.NewsletterMetadata) *newsletterJSON {
	return &newsletterJSON{
		JID:         jid.String(),
		Name:        n.ThreadMeta.Name.Text,
		Description: n.ThreadMeta.Description.Text,
		Subscribers: n.ThreadMeta.SubscriberCount,
		Verified:    n.ThreadMeta.VerificationState == types.NewsletterVerificationStateVerified,
		PictureID:   nullableString(newsletterPictureID(n)),
	}
}
