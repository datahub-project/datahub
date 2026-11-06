import { Divider, TabButtons } from '@components';
import React, { useState } from 'react';
import styled from 'styled-components';

const TabsWrapper = styled.div`
    margin: 12px 24px;
`;

const TabContent = styled.div`
    padding: 12px 24px;
`;

const StyledDivider = styled(Divider)`
    margin: 12px 0px;
`;

type Props = {
    defaultSelectedTab: string;
    tabs: {
        key: string;
        label: React.ReactNode;
        content: React.ReactNode;
        disabled?: boolean;
        tooltip?: React.ReactNode;
    }[];
};

export const AssertionTabs = ({ defaultSelectedTab, tabs }: Props) => {
    const [selectedTab, setSelectedTab] = useState<string>(defaultSelectedTab);
    return (
        <>
            {tabs.length > 1 && (
                <>
                    <TabsWrapper>
                        <TabButtons
                            tabs={tabs.map(({ key, label, disabled, tooltip }) => ({ key, label, disabled, tooltip }))}
                            activeTab={selectedTab}
                            onTabClick={setSelectedTab}
                            fit="hug"
                        />
                    </TabsWrapper>
                    <StyledDivider />
                </>
            )}
            <TabContent>{tabs.find((tab) => tab.key === selectedTab)?.content}</TabContent>
        </>
    );
};
