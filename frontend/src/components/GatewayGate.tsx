import { useEffect, useRef, useState } from 'react'
import { ArrowRight, Box, Check, ChevronDown, Eye, EyeOff, Fingerprint, KeyRound, LoaderCircle, LockKeyhole, Network, RefreshCw, Route, ShieldCheck, TriangleAlert } from 'lucide-react'
import { api, ApiError } from '../api'
import type { Language } from '../i18n'
import { useWorkspace, useTranslation } from '../workspace'
import { authenticationRequest, authenticationResponse, passkeySupported } from '../passkey'
import { BackupRestoreDialog } from './BackupRestoreDialog'
import { KeyPanel } from './KeyPanel'

const languages: Language[] = ['English', '简体中文', '日本語']

export function LanguagePicker() {
  const t = useTranslation()
  const { settings, setSettings } = useWorkspace()
  return <label className="gateway-setup-language"><span className="sr-only">{t('language')}</span><select aria-label={t('language')} value={settings.language} onChange={(event) => setSettings({ ...settings, language: event.target.value as Language })}>{languages.map((language) => <option key={language} value={language}>{language}</option>)}</select><ChevronDown size={15} aria-hidden="true" /></label>
}

function PasswordField({ id, label, value, onChange, autoComplete, disabled, visible, onToggle }: {
  id: string
  label: string
  value: string
  onChange: (value: string) => void
  autoComplete: string
  disabled: boolean
  visible: boolean
  onToggle: () => void
}) {
  const t = useTranslation()
  return <div className="gateway-setup-field">
    <label htmlFor={id}>{label}</label>
    <div className="gateway-setup-password">
      <input id={id} className="field" type={visible ? 'text' : 'password'} required minLength={8} value={value} onChange={(event) => onChange(event.target.value)} autoComplete={autoComplete} disabled={disabled} />
      <button type="button" className="icon-button" aria-label={visible ? t('gatewayHidePassword') : t('gatewayShowPassword')} title={visible ? t('gatewayHidePassword') : t('gatewayShowPassword')} aria-pressed={visible} onClick={onToggle} disabled={disabled}>{visible ? <EyeOff size={18} /> : <Eye size={18} />}</button>
    </div>
  </div>
}

function ConnectionScreen({ headingRef }: { headingRef: React.RefObject<HTMLHeadingElement> }) {
  const { status, initialization, error, checkGateway } = useWorkspace()
  const t = useTranslation()
  const [retrying, setRetrying] = useState(false)
  const retry = async () => {
    setRetrying(true)
    try { await checkGateway() } catch { /* Workspace exposes the sanitized error. */ }
    finally { setRetrying(false) }
  }
  const failed = status === 'error'
  return <section className="gateway-setup-panel glass-panel gateway-connection-panel" aria-busy={retrying || status === 'loading'}>
    <div className="gateway-setup-content">
      <span className={`gateway-setup-state-icon ${failed ? 'error' : ''}`}>{failed ? <TriangleAlert size={23} /> : <Network size={23} />}</span>
      <h1 ref={headingRef} tabIndex={-1}>{failed ? t('gatewayConnectionFailed') : t('gatewayChecking')}</h1>
      <p className="gateway-setup-description">{failed ? t('gatewayConnectionFailedHint') : t('gatewayCheckingHint')}</p>
      <div className="gateway-setup-origin"><span>{t('gatewayManagementApi')}</span><code>{window.location.origin}</code><small>{t('gatewaySameOrigin')}</small></div>
      {failed
        ? <>
          <p className="gateway-setup-error" role="alert">{error}</p>
          <button type="button" className="button primary gateway-setup-submit" onClick={() => void retry()} disabled={retrying}>{retrying ? <LoaderCircle className="gateway-setup-spinner" size={17} /> : <RefreshCw size={17} />}{retrying ? t('gatewayRetrying') : t('gatewayRetry')}</button>
        </>
        : <p className="gateway-setup-busy" aria-live="polite"><LoaderCircle className="gateway-setup-spinner" size={18} />{initialization === null ? t('gatewayChecking') : t('gatewayCheckingHint')}</p>}
    </div>
  </section>
}

function SetupWizard({ headingRef }: { headingRef: React.RefObject<HTMLHeadingElement> }) {
  const { login, checkGateway } = useWorkspace()
  const t = useTranslation()
  const [username, setUsername] = useState('')
  const [token, setToken] = useState('')
  const [password, setPassword] = useState('')
  const [confirmation, setConfirmation] = useState('')
  const [passwordVisible, setPasswordVisible] = useState(false)
  const [confirmationVisible, setConfirmationVisible] = useState(false)
  // Chosen once, at creation: a primary owns its configuration, a replica
  // mirrors a primary it is paired with afterwards (Settings → Site role).
  const [siteRole, setSiteRole] = useState<'primary' | 'replica'>('primary')
  const [busy, setBusy] = useState(false)
  const [message, setMessage] = useState('')
  const [recovering, setRecovering] = useState(false)
  const confirmationRef = useRef<HTMLInputElement>(null)

  const submit = async (event: React.FormEvent) => {
    event.preventDefault()
    setMessage('')
    if (password !== confirmation) {
      confirmationRef.current?.setCustomValidity(t('gatewayPasswordMismatch'))
      confirmationRef.current?.reportValidity()
      return
    }
    confirmationRef.current?.setCustomValidity('')
    setBusy(true)
    let bootstrapCompleted = false
    try {
      await api('/api/v1/auth/bootstrap', {
        method: 'POST',
        body: JSON.stringify({ username, password, token, site_role: siteRole }),
      })
      bootstrapCompleted = true
      await login(username, password)
    } catch (cause) {
      if (bootstrapCompleted || !(cause instanceof ApiError)) {
        // Initialization may have completed despite a failed follow-up request; re-read the real state.
        try {
          const result = await checkGateway()
          setMessage(result.initialized ? t('gatewayInitializedLogin') : cause instanceof Error ? cause.message : t('gatewayUnavailable'))
        } catch {
          setMessage(cause instanceof ApiError ? cause.message : t('gatewayRetryHint'))
        }
      } else {
        setMessage(cause.message)
      }
    } finally { setBusy(false) }
  }

  return <>
    <section className="gateway-setup-intro" aria-label={t('gatewaySecurityOverview')}>
      <p className="gateway-setup-eyebrow">{t('gatewayEyebrow')}</p>
      <h2>{t('gatewayIntroTitle')}</h2>
      <p className="gateway-setup-intro-body">{t('gatewayIntroBody')}</p>
      <div className="gateway-setup-route" aria-label={t('gatewayRouteFlow')}>
        <div><span><Box size={21} /></span><strong>{t('gatewayProvider')}</strong></div>
        <i aria-hidden="true" />
        <div><span><Route size={21} /></span><strong>{t('gatewayRoute')}</strong></div>
        <i aria-hidden="true" />
        <div><span><ArrowRight size={21} /></span><strong>{t('gatewayApplication')}</strong></div>
      </div>
      <div className="gateway-setup-security">
        <div><ShieldCheck size={19} /><p><strong>{t('gatewayTokenSecurity')}</strong><span>{t('gatewayTokenSecurityHint')}</span></p></div>
        <div><LockKeyhole size={19} /><p><strong>{t('gatewaySessionSecurity')}</strong><span>{t('gatewaySessionSecurityHint')}</span></p></div>
      </div>
      <p className="gateway-setup-mobile-security"><ShieldCheck size={17} />{t('gatewayMobileSecurity')}</p>
    </section>
    <section className="gateway-setup-panel glass-panel" aria-busy={busy}>
      <ol className="gateway-setup-steps" aria-label={t('gatewaySetupProgress')}>
        {[t('gatewayStepConnect'), t('gatewayStepInitialize'), t('gatewayStepConsole')].map((label, index) => <li key={label} className={index === 0 ? 'complete' : index === 1 ? 'active' : ''} aria-current={index === 1 ? 'step' : undefined}><span>{index === 0 ? <Check size={13} /> : index + 1}</span><small>{label}</small></li>)}
      </ol>
      <div className="gateway-setup-content">
        <span className="gateway-setup-state-icon"><ShieldCheck size={23} /></span>
        <h1 ref={headingRef} tabIndex={-1}>{t('gatewayInitializeTitle')}</h1>
        <p className="gateway-setup-description">{t('gatewayInitializeHint')}</p>
        <div className="gateway-setup-origin"><span>{t('gatewayManagementApi')}</span><code>{window.location.origin}</code><small>{t('gatewaySameOrigin')}</small></div>
        <form onSubmit={submit}>
          <fieldset className="gateway-site-role" disabled={busy}>
            <legend>{t('gatewaySiteRole')}</legend>
            <div className="gateway-site-role-options">
              {([
                { value: 'primary', label: t('gatewaySiteRolePrimary'), hint: t('gatewaySiteRolePrimaryHint') },
                { value: 'replica', label: t('gatewaySiteRoleReplica'), hint: t('gatewaySiteRoleReplicaHint') },
              ] as const).map((option) => (
                <button
                  key={option.value}
                  type="button"
                  role="radio"
                  aria-checked={siteRole === option.value}
                  className={`gateway-site-role-option${siteRole === option.value ? ' selected' : ''}`}
                  onClick={() => setSiteRole(option.value)}
                >
                  <strong>{option.label}</strong>
                  <small>{option.hint}</small>
                </button>
              ))}
            </div>
          </fieldset>
          <div className="gateway-setup-field"><label htmlFor="gateway-username">{t('gatewayUsername')}</label><input id="gateway-username" className="field" required value={username} onChange={(event) => setUsername(event.target.value)} autoComplete="username" disabled={busy} /></div>
          <div className="gateway-setup-field"><label htmlFor="gateway-token">{t('gatewayBootstrapToken')}</label><input id="gateway-token" className="field" required value={token} onChange={(event) => setToken(event.target.value)} autoComplete="off" disabled={busy} /><small>{t('gatewayBootstrapTokenHint')}</small></div>
          <PasswordField id="gateway-password" label={t('gatewayNewPassword')} value={password} onChange={(value) => { setPassword(value); confirmationRef.current?.setCustomValidity('') }} autoComplete="new-password" disabled={busy} visible={passwordVisible} onToggle={() => setPasswordVisible((value) => !value)} />
          <div className="gateway-setup-field"><label htmlFor="gateway-confirmation">{t('gatewayConfirmPassword')}</label><input ref={confirmationRef} id="gateway-confirmation" className="field" type={confirmationVisible ? 'text' : 'password'} required minLength={8} value={confirmation} onChange={(event) => { setConfirmation(event.target.value); event.target.setCustomValidity('') }} autoComplete="new-password" disabled={busy} /><small>{t('gatewayPasswordHint')}</small></div>
          <button type="button" className="button text-button gateway-setup-confirm-toggle" aria-label={confirmationVisible ? t('gatewayHidePassword') : t('gatewayShowPassword')} aria-pressed={confirmationVisible} onClick={() => setConfirmationVisible((value) => !value)} disabled={busy}>{confirmationVisible ? <EyeOff size={16} /> : <Eye size={16} />}{confirmationVisible ? t('gatewayHidePassword') : t('gatewayShowPassword')}</button>
          {message && <p className="gateway-setup-error" role="alert">{message}</p>}
          <button type="submit" className="button primary gateway-setup-submit" disabled={busy}>{busy ? <LoaderCircle className="gateway-setup-spinner" size={17} /> : <ShieldCheck size={17} />}{busy ? t('gatewayAuthenticating') : t('gatewayInitialize')}</button>
          <span className="sr-only" aria-live="polite">{busy ? t('gatewayAuthenticating') : ''}</span>
        </form>
        <button type="button" className="button text-button gateway-setup-recover" onClick={() => setRecovering(true)}>{t('backupRecoverFromBackup')}</button>
        {recovering && <BackupRestoreDialog open mode="recovery" token={token.trim()} onClose={() => setRecovering(false)} />}
      </div>
    </section>
  </>
}

type LoginMode = 'account' | 'key'

function LoginScreen({ headingRef }: { headingRef: React.RefObject<HTMLHeadingElement> }) {
  const { login, loginWithPasskey, signInWithKey, keyRestoreNotice, checkGateway } = useWorkspace()
  const t = useTranslation()
  const [mode, setMode] = useState<LoginMode>('account')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [passwordVisible, setPasswordVisible] = useState(false)
  const [clientKey, setClientKey] = useState('')
  const [keyVisible, setKeyVisible] = useState(false)
  const [busy, setBusy] = useState(false)
  const [passkeyBusy, setPasskeyBusy] = useState(false)
  const [message, setMessage] = useState('')
  const retryInFlight = useRef(false)

  const switchMode = (next: LoginMode) => {
    setMode(next)
    setMessage('')
  }
  const retryKey = async () => {
    if (retryInFlight.current) return
    retryInFlight.current = true
    setBusy(true)
    setMessage('')
    try { await checkGateway() } catch { /* The connection screen handles gateway errors. */ }
    finally {
      retryInFlight.current = false
      setBusy(false)
    }
  }
  const submit = async (event: React.FormEvent) => {
    event.preventDefault()
    setBusy(true)
    setMessage('')
    try {
      if (mode === 'key') await signInWithKey(clientKey.trim())
      else await login(username, password)
    } catch (cause) { setMessage(cause instanceof Error ? cause.message : String(cause)) }
    finally { setBusy(false) }
  }
  const signInWithPasskey = async () => {
    setPasskeyBusy(true)
    setMessage('')
    try {
      const start = await api<{ challenge: string; options: { publicKey: Parameters<typeof authenticationRequest>[0] } }>('/api/v1/auth/passkey/login/options', { method: 'POST', body: '{}' })
      const credential = await navigator.credentials.get({ publicKey: authenticationRequest(start.options.publicKey) })
      if (!credential) throw new Error(t('passkeyCancelled'))
      await loginWithPasskey(authenticationResponse(credential as PublicKeyCredential), start.challenge)
    } catch (cause) {
      if (cause instanceof DOMException && cause.name === 'NotAllowedError') setMessage(t('passkeyCancelled'))
      else setMessage(cause instanceof Error ? cause.message : String(cause))
    } finally { setPasskeyBusy(false) }
  }

  // A client key signs in with the key itself; no console account is involved.
  const byKey = mode === 'key'
  return <section className="gateway-login-card glass-panel" aria-busy={busy || passkeyBusy}>
    <span className="gateway-login-icon">{byKey ? <KeyRound size={23} /> : <LockKeyhole size={23} />}</span>
    <h1 ref={headingRef} tabIndex={-1}>{t('gatewayLoginTitle')}</h1>
    <p className="gateway-login-description">{t(byKey ? 'gatewayKeyHint' : 'gatewayLoginHint')}</p>
    {keyRestoreNotice && <>
      <p className="gateway-setup-error" role="alert">{t(keyRestoreNotice)}</p>
      <button type="button" className="button secondary gateway-setup-submit" onClick={() => void retryKey()} disabled={busy || passkeyBusy}><RefreshCw size={17} />{t('keyPanelRestoreRetry')}</button>
    </>}
    <div className="segmented gateway-login-mode" role="group" aria-label={t('gatewayLoginTitle')}>
      <button type="button" className={byKey ? '' : 'active'} aria-pressed={!byKey} onClick={() => switchMode('account')} disabled={busy}>{t('gatewayLoginModeUser')}</button>
      <button type="button" className={byKey ? 'active' : ''} aria-pressed={byKey} onClick={() => switchMode('key')} disabled={busy}>{t('gatewayLoginModeKey')}</button>
    </div>
    <form onSubmit={submit}>
      {byKey
        ? <PasswordField id="gateway-client-key" label={t('gatewayKeyLabel')} value={clientKey} onChange={setClientKey} autoComplete="off" disabled={busy} visible={keyVisible} onToggle={() => setKeyVisible((value) => !value)} />
        : <>
          <div className="gateway-setup-field"><label htmlFor="gateway-username">{t('gatewayUsername')}</label><input id="gateway-username" className="field" required value={username} onChange={(event) => setUsername(event.target.value)} autoComplete="username" disabled={busy || passkeyBusy} /></div>
          <PasswordField id="gateway-password" label={t('gatewayPassword')} value={password} onChange={setPassword} autoComplete="current-password" disabled={busy || passkeyBusy} visible={passwordVisible} onToggle={() => setPasswordVisible((value) => !value)} />
        </>}
      {message && <p className="gateway-setup-error" role="alert">{message}</p>}
      <button type="submit" className="button primary gateway-setup-submit" disabled={busy || passkeyBusy}>{busy ? <LoaderCircle className="gateway-setup-spinner" size={17} /> : (byKey ? <KeyRound size={17} /> : <LockKeyhole size={17} />)}{busy ? t('gatewayAuthenticating') : t(byKey ? 'gatewayKeySignIn' : 'gatewaySignIn')}</button>
      <span className="sr-only" aria-live="polite">{busy ? t('gatewayAuthenticating') : ''}</span>
      {!byKey && passkeySupported() && <button type="button" className="button secondary gateway-setup-submit" onClick={() => void signInWithPasskey()} disabled={busy || passkeyBusy}>{passkeyBusy ? <LoaderCircle className="gateway-setup-spinner" size={17} /> : <Fingerprint size={17} />}{passkeyBusy ? t('passkeyWaiting') : t('passkeySignIn')}</button>}
    </form>
    {!byKey && <p className="gateway-login-note"><ShieldCheck size={15} /><span>{t(window.location.protocol === 'https:' ? 'gatewaySessionSecurityHint' : 'gatewaySessionSecurityHttpHint')}</span></p>}
  </section>
}

export function GatewayGate({ children }: { children: React.ReactNode }) {
  const { status, initialization, keySession } = useWorkspace()
  const headingRef = useRef<HTMLHeadingElement>(null)
  const screen = `${status}-${initialization === false ? 'setup' : initialization === true ? 'login' : 'probing'}`

  useEffect(() => { headingRef.current?.focus() }, [screen])

  // A tab that signed in with a client key sees that key's panel instead of
  // the console.
  if (status === 'ready') return keySession ? <KeyPanel /> : children

  const probing = status === 'loading' || status === 'error' || initialization === null
  const setup = !probing && initialization === false
  return <main className={`gateway-setup${setup ? '' : ' gateway-centered'}`}>
    <header className="gateway-setup-header">
      <span className="brand"><span className="brand-symbol" aria-hidden="true"><i /><i /><i /></span>Sepia<span className="brand-dot">.</span></span>
      <LanguagePicker />
    </header>
    {setup
      ? <div className="gateway-setup-layout"><SetupWizard headingRef={headingRef} /></div>
      : <div className="gateway-centered-body">{probing ? <ConnectionScreen headingRef={headingRef} /> : <LoginScreen headingRef={headingRef} />}</div>}
  </main>
}