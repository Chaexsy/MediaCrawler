import { useState } from 'react'
import { Toaster } from 'sonner'
import {
  EnvironmentCheck,
  isEnvChecked,
} from '@/components/env/EnvironmentCheck'
import {
  LicenseDisclaimer,
  isLicenseAccepted,
} from '@/components/license/LicenseDisclaimer'
import { TaskDashboard } from '@/components/tasks/TaskDashboard'

function App() {
  const [licenseAccepted, setLicenseAccepted] = useState(() =>
    isLicenseAccepted(),
  )
  const [envChecked, setEnvChecked] = useState(() => isEnvChecked())
  const [showDisclaimer, setShowDisclaimer] = useState(false)
  return (
    <>
      {(!licenseAccepted || showDisclaimer) && (
        <LicenseDisclaimer
          onAccept={() => {
            setLicenseAccepted(true)
            setShowDisclaimer(false)
          }}
        />
      )}
      {licenseAccepted && !showDisclaimer && !envChecked && (
        <EnvironmentCheck onCheckComplete={() => setEnvChecked(true)} />
      )}
      <TaskDashboard onShowDisclaimer={() => setShowDisclaimer(true)} />
      <Toaster position="top-right" richColors closeButton />
    </>
  )
}
export default App
