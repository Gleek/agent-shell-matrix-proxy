;;; agent-shell-matrix-quiet-receipts.el --- Scoped Darbar receipts -*- lexical-binding: t; -*-

(require 'json)
(require 'subr-x)

(defvar agent-shell-matrix-quiet--directory nil)
(declare-function agent-shell-matrix-handoff--relay-async "agent-shell-matrix-handoff")
(declare-function master-background-updates--read-record "master-background-updates")
(declare-function master-background-updates--session "master-background-updates")
(declare-function master-background-updates--current-generation-p "master-background-updates")
(declare-function master-background-updates--revision-key "master-background-updates")
(declare-function master-background-updates--record-path "master-background-updates")
(defvar master-background-updates--rendered)
(defvar master-background-updates--target)
(defvar agent-shell-matrix-quiet--enabled-since nil)
(defvar-local agent-shell-matrix-quiet--pending nil)

(defun agent-shell-matrix-quiet--scope ()
  "Return the current handoff when it exactly matches the receipt approval."
  (let* ((handoff (bound-and-true-p agent-shell-matrix-handoff--state))
         (target (bound-and-true-p master-background-updates--target))
         (approval-file (and agent-shell-matrix-quiet--directory
                             (expand-file-name "quiet-receipts.json"
                                               agent-shell-matrix-quiet--directory))))
    (when (and handoff target
               (eq (current-buffer) (cdr (assoc "shell_buffer" handoff)))
               approval-file (file-readable-p approval-file))
      (let* ((approval (master-background-updates--read-record approval-file))
             (session (alist-get 'session approval))
             (room (alist-get 'room approval)))
        (when (and (stringp session) (stringp room)
                   (equal session (cdr (assoc "session_id" handoff)))
                   (equal room (cdr (assoc "room_id" handoff)))
                   (equal session (plist-get target :session))
                   (equal session (master-background-updates--session))
                   (equal (alist-get 'root approval) (plist-get target :root)))
          handoff)))))

(defun agent-shell-matrix-quiet--enqueued (file)
  "Remember live publications for the current handoff, excluding old ledger entries."
  (with-demoted-errors "Matrix quiet receipt enqueue: %S"
    (when-let* ((handoff (agent-shell-matrix-quiet--scope))
                (attrs (file-attributes file))
                ((not (time-less-p (file-attribute-modification-time attrs)
                                   agent-shell-matrix-quiet--enabled-since))))
      (setf (alist-get file agent-shell-matrix-quiet--pending nil nil #'equal)
            (cons agent-shell-matrix-quiet--enabled-since handoff)))))

(defun agent-shell-matrix-quiet--claim (id handoff)
  "Reserve one Matrix send for ID, before the outbound request."
  (let* ((directory (expand-file-name "quiet-receipts-sent" agent-shell-matrix-quiet--directory))
         (key (secure-hash 'sha256
                           (prin1-to-string
                            (list (cdr (assoc "room_id" handoff))
                                  (cdr (assoc "session_id" handoff)) id))))
         (marker (expand-file-name key directory)))
    (make-directory directory t)
    (set-file-modes directory #o700)
    (condition-case nil
        (progn (write-region "" nil marker nil 'silent nil 'excl) t)
      (file-already-exists nil))))

(defun agent-shell-matrix-quiet--send (id handoff)
  (when-let* ((record (cdr (assoc id master-background-updates--rendered)))
              (issue (alist-get 'issue record))
              (session (cdr (assoc "session_id" handoff)))
              ((equal session (alist-get 'conversation record)))
              ((master-background-updates--current-generation-p record))
              ((if (alist-get 'generation record)
                   (equal id (master-background-updates--revision-key issue (alist-get 'close record)))
                 (and (equal id issue)
                      (equal (alist-get 'owner record)
                             (cdr (assoc issue (plist-get master-background-updates--target :routes))))
                      (assoc issue (plist-get master-background-updates--target :routes)))))
              (text (or (alist-get 'body record) (alist-get 'summary record)))
              ((and (stringp text) (not (string-blank-p text))))
              ((agent-shell-matrix-quiet--claim id handoff)))
    (agent-shell-matrix-handoff--relay-async
     (cdr (assoc "room_id" handoff)) session
     (concat "Background update · " issue "\n\n"
             text
             (when (not (alist-get 'body record))
               (mapconcat (lambda (bullet) (concat "\n• " bullet))
                          (alist-get 'bullets record) ""))))))

(defun agent-shell-matrix-quiet--render (original file)
  "Mirror FILE only on its first successful Darbar render for this handoff."
  (let* ((pending (alist-get file agent-shell-matrix-quiet--pending nil nil #'equal))
         (handoff (and (eq (car pending) agent-shell-matrix-quiet--enabled-since)
                       (cdr pending)))
         (id (and handoff (file-name-base file)))
         (shown (and id (ignore-errors
                          (master-background-updates--record-path id ".shown"))))
         (new (and shown (not (file-exists-p shown)))))
    (prog1 (funcall original file)
      (when pending
        (setq agent-shell-matrix-quiet--pending
              (assoc-delete-all file agent-shell-matrix-quiet--pending))
        (with-demoted-errors "Matrix quiet receipt delivery: %S"
          (when (and new (file-exists-p shown)
                     (equal file (master-background-updates--record-path id ".json"))
                     (eq handoff (agent-shell-matrix-quiet--scope)))
            (agent-shell-matrix-quiet--send id handoff)))))))

(defun agent-shell-matrix-quiet-receipts-enable (directory)
  "Forward newly rendered, approved Darbar receipts using private DIRECTORY.
DIRECTORY contains quiet-receipts.json and stores per-receipt deduplication markers."
  (let ((directory (file-name-as-directory (expand-file-name directory))))
    (unless (equal directory agent-shell-matrix-quiet--directory)
      (setq agent-shell-matrix-quiet--directory directory
            agent-shell-matrix-quiet--enabled-since (current-time))))
  (with-eval-after-load 'master-background-updates
    (advice-add 'master-background-updates--enqueue :after #'agent-shell-matrix-quiet--enqueued)
    (advice-add 'master-background-updates--render :around #'agent-shell-matrix-quiet--render)))

(provide 'agent-shell-matrix-quiet-receipts)

;;; agent-shell-matrix-quiet-receipts.el ends here
